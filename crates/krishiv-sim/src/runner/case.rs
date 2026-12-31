// SPDX-License-Identifier: Apache-2.0
//! A [`Case`]: everything a run does, as data. A seed draws one; its JSON
//! form, with fields changed by hand, replays or narrows a failure.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::compare::Compare;
use super::generate::Tree;
use crate::exchange::Fault;
use crate::faults::{What, When};
use crate::messages::{Effect, Kind, MessageRule};
use crate::store::{Moment, Op, Pick, Rule};
use crate::{COORDINATOR, internal};
use krishiv_common::error::KrishivError;

/// One stream of random numbers of a seed (SplitMix64). Each use draws from
/// the stream of its name, so drawing more in one changes nothing in the
/// others.
#[derive(Debug, Clone)]
pub struct Draw(u64);

impl Draw {
    /// The stream `name` of `seed`.
    #[must_use]
    pub fn new(seed: u64, name: &str) -> Self {
        let mut d = Self(seed ^ fnv(FNV, name.as_bytes()));
        // Neighbouring seeds start far apart.
        Self(d.number())
    }

    /// The next number.
    pub fn number(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number in `from..=to`.
    pub fn within(&mut self, from: u64, to: u64) -> u64 {
        from + self.number() % (to.saturating_sub(from) + 1)
    }

    /// True `percent` times in a hundred.
    pub fn chance(&mut self, percent: u64) -> bool {
        self.number() % 100 < percent
    }

    /// One of `items`, which must not be empty.
    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        let i = usize::try_from(self.number() % (items.len().max(1) as u64)).unwrap_or(0);
        &items[i]
    }
}

/// What happens to the link between two hosts.
type OnLink = fn(String, String) -> What;

/// FNV-1a's start value.
pub(crate) const FNV: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a over `bytes`, going on from `hash`: a hash that is the same in
/// every process and build.
pub(crate) fn fnv(hash: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(hash, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// A query of a case.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    /// Its name in reports.
    pub name: String,
    /// Its text.
    pub sql: String,
    /// How its rows are compared.
    #[serde(default)]
    pub compare: Compare,
    /// The tree its text was written from, if it was generated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tree: Option<Tree>,
}

/// The faults of a case.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Faults {
    /// Single messages lost, repeated or late.
    #[serde(default)]
    pub messages: Vec<MessageRule>,
    /// Crashes, restarts and broken links, by simulated time.
    #[serde(default)]
    pub events: Vec<(When, What)>,
    /// Failing object-store requests of the workers.
    #[serde(default)]
    pub store: Vec<Rule>,
    /// A map task killed once.
    #[serde(default)]
    pub killed: Option<Fault>,
    /// The simulated milliseconds after which nothing fails any more; the
    /// cluster must then answer every query again.
    pub until_ms: u64,
}

impl Faults {
    /// A line for each fault.
    #[must_use]
    pub fn describe(&self) -> Vec<String> {
        let messages = self
            .messages
            .iter()
            .map(|m| format!("{:?} requests {}..{}: {:?}", m.kind, m.from, m.to, m.effect));
        let events = self.events.iter().map(|(when, what)| match when {
            When::At(t) => format!("at {} ms: {what}", t.as_millis()),
            other => format!("{other:?}: {what}"),
        });
        let store = self.store.iter().map(|r| format!("store: {r:?}"));
        let killed = self.killed.iter().map(|k| format!("killed task: {k:?}"));
        messages.chain(events).chain(store).chain(killed).collect()
    }
}

/// What a run does (see the module docs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Case {
    /// The scenario it was drawn for.
    pub scenario: String,
    /// The seed: also of the simulated schedule and the queries' execution.
    pub seed: u64,
    /// Worker hosts.
    pub workers: usize,
    /// Reduce partitions per hash exchange.
    pub partitions: u32,
    /// Driver slots per pipeline on each host.
    pub slots: usize,
    /// The bytes of a scan's splits.
    pub split_bytes: u64,
    /// Session settings.
    pub conf: Vec<(String, String)>,
    /// The queries, run in this order.
    pub queries: Vec<Query>,
    /// How many of them run at the same time.
    pub jobs: usize,
    /// The faults; `None` draws them from the seed after a run without any.
    #[serde(default)]
    pub faults: Option<Faults>,
    /// A planted break: this happens to every fetch of the run with faults.
    /// The checks must notice.
    #[serde(default)]
    pub broken: Option<Effect>,
}

/// The scenarios' names.
pub const SCENARIOS: [&str; 2] = ["tpch", "generated"];

impl Case {
    /// The case of `seed` in `scenario`, its faults still to be drawn.
    ///
    /// # Errors
    /// An unknown scenario, or a query file that cannot be read.
    pub fn draw(scenario: &str, seed: u64) -> Result<Self, KrishivError> {
        let mut c = Draw::new(seed, "cluster");
        let mut conf = vec![("spark.sql.ansi.enabled".to_owned(), "true".to_owned())];
        let workers = *c.pick(&[1, 2, 2, 3, 3, 4]);
        let partitions = *c.pick(&[1, 2, 3, 4, 4, 5, 8]);
        let slots = *c.pick(&[1, 2, 2, 3]);
        let split_bytes = *c.pick(&[64 << 10, 256 << 10, 1 << 20, 128 << 20]);
        // Mostly the default (10 MiB, so nearly every join broadcasts here).
        if let Some(bytes) = c.pick(&[None, None, Some("-1"), Some("20000")]) {
            let key = "spark.sql.autoBroadcastJoinThreshold";
            conf.push((key.to_owned(), (*bytes).to_owned()));
        }
        let mut w = Draw::new(seed, "workload");
        let queries = match scenario {
            "tpch" => tpch_queries(&mut w)?,
            "generated" => (1..=w.within(3, 6))
                .map(|i| Tree::draw(&mut w).query(&format!("g{i}")))
                .collect(),
            other => {
                return Err(internal(format!(
                    "no scenario {other:?}; there are {SCENARIOS:?}"
                )));
            }
        };
        Ok(Self {
            scenario: scenario.to_owned(),
            seed,
            workers,
            partitions,
            slots,
            split_bytes,
            conf,
            jobs: *w.pick(&[1, 1, 2, 3]),
            queries,
            faults: None,
            broken: None,
        })
    }
}

/// Two to four of the 22 TPC-H queries.
fn tpch_queries(w: &mut Draw) -> Result<Vec<Query>, KrishivError> {
    let mut left: Vec<u64> = (1..=22).collect();
    (0..w.within(2, 4))
        .map(|_| {
            let i = usize::try_from(w.number() % (left.len() as u64)).unwrap_or(0);
            let name = format!("q{:02}", left.swap_remove(i));
            let path = super::tables::repo().join(format!("bench/queries/tpch/{name}.sql"));
            let sql = std::fs::read_to_string(&path)
                .map_err(|e| internal(format!("read {}: {e}", path.display())))?;
            Ok(Query {
                name,
                sql,
                ..Query::default()
            })
        })
        .collect()
}

/// What a run without faults showed: where faults can hit.
#[derive(Debug, Clone, Default)]
pub(crate) struct Calm {
    /// Requests per kind.
    pub(crate) requests: BTreeMap<Kind, u64>,
    /// When the queries ran, in simulated milliseconds.
    pub(crate) from_ms: u64,
    pub(crate) to_ms: u64,
    /// The workers' object-store reads before and after the queries.
    pub(crate) reads: (u64, u64),
}

/// Draws one to three kinds of fault for `case`, at times and on messages
/// that the run without faults had.
pub(crate) fn draw_faults(case: &Case, calm: &Calm) -> Faults {
    let mut d = Draw::new(case.seed, "faults");
    let mut kinds = vec!["messages", "messages", "crash", "link", "kill", "store"];
    let mut f = Faults::default();
    let span = calm.to_ms.saturating_sub(calm.from_ms).max(1);
    let worker = |d: &mut Draw| {
        let i = d.within(0, (case.workers.max(1) - 1) as u64);
        format!("worker-{i}")
    };
    let at = |ms: u64| When::At(Duration::from_millis(ms));
    let mut events: Vec<(u64, What)> = Vec::new();
    for _ in 0..d.within(1, 3) {
        let kind = *d.pick(&kinds);
        kinds.retain(|k| *k != kind);
        match kind {
            "messages" => {
                let rules = draw_messages(calm, &mut Draw::new(case.seed, "network"));
                f.messages = rules;
            }
            "crash" => {
                let host = worker(&mut d);
                let from = calm.from_ms + d.within(0, span);
                events.push((from, What::Crash(host.clone())));
                events.push((from + d.within(10, 3000), What::Restart(host)));
            }
            "link" => {
                let a = worker(&mut d);
                let b = match worker(&mut d) {
                    b if b == a || d.chance(40) => COORDINATOR.to_owned(),
                    b => b,
                };
                let from = calm.from_ms + d.within(0, span);
                let to = from + d.within(10, 12_000);
                let (cut, mend): (OnLink, OnLink) = match d.within(0, 3) {
                    0 => (What::Partition, What::Heal),
                    1 => (What::PartitionOneWay, What::HealOneWay),
                    2 => (
                        |a, b| What::PartitionOneWay(b, a),
                        |a, b| What::HealOneWay(b, a),
                    ),
                    _ => (What::Hold, What::Release),
                };
                events.push((from, cut(a.clone(), b.clone())));
                events.push((to, mend(a, b)));
            }
            "kill" => {
                f.killed = Some(Fault {
                    map: u32::try_from(d.within(0, 3)).unwrap_or(0),
                    attempt: 0,
                    after: u32::try_from(d.within(0, 3)).unwrap_or(0),
                });
            }
            _ => {
                let mut s = Draw::new(case.seed, "disk");
                for _ in 0..s.within(1, 3) {
                    let n = s.within(calm.reads.0, calm.reads.1);
                    f.store.push(Rule {
                        op: Op::Get,
                        pick: Pick::Nth(n, n + s.within(1, 2)),
                        moment: *s.pick(&[Moment::Before, Moment::After]),
                    });
                }
            }
        }
    }
    // Stable: a crash stays before its own restart.
    events.sort_by_key(|(ms, _)| *ms);
    let last = events.last().map_or(0, |(ms, _)| *ms);
    f.events = events.into_iter().map(|(ms, w)| (at(ms), w)).collect();
    f.until_ms = last.max(calm.to_ms) + 1;
    f
}

fn draw_messages(calm: &Calm, d: &mut Draw) -> Vec<MessageRule> {
    let mut rules = Vec::new();
    for _ in 0..d.within(1, 3) {
        // A plan may have no exchange between workers, so no fetch.
        let kind = *d.pick(&[
            Kind::Run,
            Kind::Run,
            Kind::Fetch,
            Kind::Fetch,
            Kind::Release,
        ]);
        let count = calm.requests.get(&kind).copied().unwrap_or(0).max(1);
        let from = d.within(0, count - 1);
        let effect = match d.within(0, 5) {
            0 => Effect::LoseRequest,
            1 => Effect::LoseAnswer,
            2 | 3 => Effect::Twice(d.within(0, 2000)),
            4 => Effect::Hold(d.within(1, 4000)),
            _ => Effect::HoldAnswer(d.within(1, 4000)),
        };
        rules.push(MessageRule {
            kind,
            from,
            to: from + d.within(1, 3),
            effect,
        });
    }
    rules
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_draws_the_same_case_and_the_streams_are_apart() {
        assert_eq!(
            Case::draw("tpch", 5).unwrap(),
            Case::draw("tpch", 5).unwrap()
        );
        assert_ne!(
            Case::draw("tpch", 5).unwrap(),
            Case::draw("tpch", 6).unwrap()
        );
        assert_ne!(Draw::new(5, "a").number(), Draw::new(5, "b").number());
        let e = Case::draw("nothing", 1).unwrap_err();
        assert!(e.message().contains("no scenario"), "{}", e.message());
    }

    #[test]
    fn every_kind_of_fault_is_drawn_and_a_case_survives_its_json() {
        let calm = Calm {
            requests: [(Kind::Run, 20), (Kind::Fetch, 90), (Kind::Release, 4)].into(),
            from_ms: 100,
            to_ms: 9000,
            reads: (40, 200),
        };
        let mut seen = Faults::default();
        for seed in 0..60 {
            let mut case = Case::draw("tpch", seed).unwrap();
            let f = draw_faults(&case, &calm);
            assert_eq!(f, draw_faults(&case, &calm));
            assert!(!f.describe().is_empty());
            for (when, _) in &f.events {
                let When::At(t) = when else {
                    panic!("{when:?}")
                };
                assert!(t.as_millis() < u128::from(f.until_ms));
            }
            seen.messages.extend(f.messages.clone());
            seen.events.extend(f.events.clone());
            seen.store.extend(f.store.clone());
            seen.killed = seen.killed.or(f.killed);
            case.faults = Some(f);
            let text = serde_json::to_string(&case).unwrap();
            assert_eq!(serde_json::from_str::<Case>(&text).unwrap(), case);
        }
        assert!(!seen.messages.is_empty() && !seen.store.is_empty() && seen.killed.is_some());
        let has = |f: fn(&What) -> bool| seen.events.iter().any(|(_, w)| f(w));
        assert!(has(|w| matches!(w, What::Crash(_))));
        assert!(has(|w| matches!(w, What::Partition(..))));
        assert!(has(|w| matches!(w, What::PartitionOneWay(..))));
        assert!(has(|w| matches!(w, What::Hold(..))));
    }
}
