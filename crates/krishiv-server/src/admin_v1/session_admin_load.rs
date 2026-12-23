// SPDX-License-Identifier: Apache-2.0
//! `GetLoad` of [`SessionAdmin`]: how busy the server is, for an autoscaler. It reads counters and
//! the resource group tree and runs no query, so asking never makes the server look busy.

use std::collections::HashMap;

use krishiv_exec::{MetricsSnapshot, WorkloadClass};
use krishiv_session::{Privilege, ResourceGroupInfo};

use super::session_admin::{SessionAdmin, Who, timestamp};
use super::{AdminResult, CacheLoad, Call, ClassLoad, GetLoadResponse, LoadHistogram};

const CLASSES: [WorkloadClass; 4] = [
    WorkloadClass::Interactive,
    WorkloadClass::Batch,
    WorkloadClass::Background,
    WorkloadClass::Agent,
];

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// A counter's value as the whole number it counts.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a float to integer cast saturates, and the counters count whole things"
)]
fn whole(value: f64) -> i64 {
    value as i64
}

/// Queued queries and reserved memory per workload class.
///
/// A group's numbers include its children's, and a child may have another class than its parent, so
/// each group adds only what its children do not have to its own class.
fn per_class(groups: &[ResourceGroupInfo]) -> HashMap<&str, (i64, i64)> {
    let numbers = |g: &ResourceGroupInfo| {
        (
            i64::from(g.queued.unwrap_or(0)),
            g.memory_reserved_bytes.unwrap_or(0),
        )
    };
    let mut children: HashMap<&str, (i64, i64)> = HashMap::new();
    for g in groups {
        if let Some(parent) = g.parent_id.as_deref() {
            let (queued, memory) = numbers(g);
            let sum = children.entry(parent).or_default();
            sum.0 += queued;
            sum.1 += memory;
        }
    }
    let mut out: HashMap<&str, (i64, i64)> = HashMap::new();
    for g in groups {
        let (queued, memory) = numbers(g);
        let below = children.get(g.group_id.as_str()).copied().unwrap_or((0, 0));
        let own = out.entry(g.workload_class.as_str()).or_default();
        own.0 += (queued - below.0).max(0);
        own.1 += (memory - below.1).max(0);
    }
    out
}

fn queue_wait(metrics: &MetricsSnapshot, class: &str) -> LoadHistogram {
    let found = metrics.histograms.iter().find(|h| {
        h.name == "krishiv.query.queue.wait" && h.labels.iter().any(|(_, value)| value == class)
    });
    let Some(h) = found else {
        return LoadHistogram::default();
    };
    let finite = || h.buckets.iter().filter(|b| b.le.is_finite());
    LoadHistogram {
        upper_bounds: finite().map(|b| b.le).collect(),
        cumulative_counts: finite()
            .map(|b| i64::try_from(b.count).unwrap_or(i64::MAX))
            .collect(),
        count: i64::try_from(h.count).unwrap_or(i64::MAX),
        sum: h.sum,
    }
}

impl SessionAdmin {
    pub(super) fn do_get_load(&self, call: &Call) -> AdminResult<GetLoadResponse> {
        let who = Who::of(call);
        self.require(call, who.monitor, Privilege::Monitor, "GetLoad", "system")?;
        let runtime = self.runtime();
        let metrics = runtime.metrics();
        let groups = runtime.resource_group_infos(&who.principal, true);
        let by_class = (!groups.is_empty()).then(|| per_class(&groups));
        let total = |name| whole(metrics.counter(name, &[]).unwrap_or(0.0));
        let classes = CLASSES
            .into_iter()
            .map(|class| {
                let name = class.as_str();
                let labels = [("class", name)];
                let admitted = by_class
                    .as_ref()
                    .map(|m| m.get(name).copied().unwrap_or((0, 0)));
                ClassLoad {
                    workload_class: name.to_owned(),
                    running: metrics
                        .gauges
                        .iter()
                        .filter(|g| {
                            g.name == "krishiv.query.active"
                                && g.labels.iter().any(|(_, value)| value == name)
                        })
                        .map(|g| whole(g.value))
                        .sum(),
                    queued: admitted.map(|a| a.0),
                    memory_reserved_bytes: admitted.map(|a| a.1),
                    queue_wait: Some(queue_wait(&metrics, name)),
                    cpu_seconds: metrics
                        .counter("krishiv.query.cpu.time", &labels)
                        .unwrap_or(0.0),
                }
            })
            .collect();
        let caches = metrics
            .counters
            .iter()
            .filter(|c| c.name == "krishiv.cache.hits")
            .filter_map(|c| {
                Some(CacheLoad {
                    cache: c.labels.first()?.1.clone(),
                    hits: whole(c.value),
                })
            })
            .collect();
        Ok(GetLoadResponse {
            classes,
            queued: count(runtime.queued_queries()),
            spill_bytes: total("krishiv.query.spill.bytes"),
            spill_files: total("krishiv.query.spill.files"),
            caches,
            held: self.ops_for("GetLoad").ok().map(|ops| count((ops.held)())),
            live_streams: count(runtime.streams().live_count()),
            idle_since: runtime.idle_since_ms().map(timestamp),
        })
    }
}
