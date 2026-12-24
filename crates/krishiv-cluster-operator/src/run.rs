// SPDX-License-Identifier: Apache-2.0
//! The reconcile loop. Watch events of clusters, StatefulSets and pods only **name** the cluster to pass; each pass
//! reads from the API server. Every [`RESYNC`] all clusters are passed again, so a lost event costs one period.
//! Passes run one at a time: one cluster never has two.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use futures::stream::{self, Stream, StreamExt};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ObjectMeta, Time};
use kube::Api;
use kube::api::ListParams;
use kube::runtime::{WatchStreamExt, watcher};
use tokio::time::{Duration, Instant};

use crate::cluster::Cluster;
use crate::decide::Next;
use crate::kube_cluster::KubeCluster;
use crate::objects::{INSTANCE_LABEL, MANAGED_LABEL, MANAGER};
use crate::pass::{self, PassError};
use crate::settings::Settings;

/// How often every object is passed again without an event.
pub const RESYNC: Duration = Duration::from_secs(30);
/// The wait before a pass that asked to come back, or that failed.
pub const RETRY: Duration = Duration::from_secs(2);

/// The names waiting for a pass: now, first come first, or from a time on.
#[derive(Debug, Default)]
struct Queue {
    now: VecDeque<String>,
    /// The names in `now`.
    queued: BTreeSet<String>,
    later: BTreeMap<String, Instant>,
}

impl Queue {
    fn add(&mut self, name: String) {
        self.later.remove(&name);
        if self.queued.insert(name.clone()) {
            self.now.push_back(name);
        }
    }

    fn retry(&mut self, name: String, at: Instant) {
        if !self.queued.contains(&name) {
            self.later.insert(name, at);
        }
    }

    fn take(&mut self, now: Instant) -> Option<String> {
        let mut due: Vec<(Instant, String)> = self
            .later
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(name, at)| (*at, name.clone()))
            .collect();
        due.sort();
        for (_, name) in due {
            self.add(name);
        }
        let name = self.now.pop_front()?;
        self.queued.remove(&name);
        Some(name)
    }

    fn next_due(&self) -> Option<Instant> {
        self.later.values().min().copied()
    }
}

/// The names `api`'s events are about, each taken from the object by `name`.
fn names<K>(
    api: Api<K>,
    config: watcher::Config,
    name: fn(&ObjectMeta) -> Option<String>,
) -> impl Stream<Item = Result<Option<String>, String>>
where
    K: kube::Resource + Clone + serde::de::DeserializeOwned + std::fmt::Debug + Send + 'static,
{
    watcher(api, config)
        .default_backoff()
        .touched_objects()
        .map(move |o| o.map(|o| name(o.meta())).map_err(|e| e.to_string()))
}

fn own_name(meta: &ObjectMeta) -> Option<String> {
    meta.name.clone()
}

fn instance(meta: &ObjectMeta) -> Option<String> {
    meta.labels.as_ref()?.get(INSTANCE_LABEL).cloned()
}

/// Runs the clusters `settings` select until `stop` is ready. A pass under way is finished first.
pub async fn run(cluster: KubeCluster, settings: &Settings, stop: impl Future<Output = ()>) {
    let ours = watcher::Config::default().labels(&format!("{MANAGED_LABEL}={MANAGER}"));
    // A cluster that loses the label is a deletion here; its objects stay as they are.
    let own = settings.cluster_label.as_ref().map(ToString::to_string);
    let mut all = watcher::Config::default();
    let mut listed = ListParams::default();
    if let Some(own) = &own {
        all = all.labels(own);
        listed = listed.labels(own);
    }
    let clusters = names(cluster.objects.clone(), all, own_name);
    let sets = names(cluster.stateful_sets.clone(), ours.clone(), instance);
    let pods = names(cluster.pods.clone(), ours, instance);
    let events = stream::select(clusters, stream::select(sets, pods));
    let mut events = std::pin::pin!(events);
    let mut stop = std::pin::pin!(stop);
    let mut resync = tokio::time::interval(RESYNC);
    resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut queue = Queue::default();
    loop {
        let due = queue.next_due();
        // Stop, events and the resync are looked at before the next pass, so a busy queue starves none of them.
        tokio::select! {
            biased;
            () = &mut stop => return,
            _ = resync.tick() => match cluster.list(&listed).await {
                Ok(objects) => objects
                    .into_iter()
                    .filter_map(|o| o.metadata.name)
                    .for_each(|name| queue.add(name)),
                Err(e) => tracing::warn!("cannot list the clusters: {e}"),
            },
            Some(event) = events.next() => match event {
                Ok(Some(name)) => queue.add(name),
                Ok(None) => {}
                Err(e) => tracing::warn!("watch: {e}"),
            },
            () = tokio::time::sleep_until(due.unwrap_or_else(Instant::now)),
                if due.is_some() && queue.now.is_empty() => {}
            () = std::future::ready(()), if !queue.now.is_empty() => {}
        }
        let Some(name) = queue.take(Instant::now()) else {
            continue;
        };
        match one(&cluster, &name, settings).await {
            Ok(Next::Later) => {}
            Ok(Next::Soon) => queue.retry(name, Instant::now() + RETRY),
            // It will not decode until it is written again, which is an event: no retry.
            Err(e @ PassError::Decode(_)) => tracing::warn!(cluster = name, "{e}"),
            Err(e) => {
                tracing::warn!(cluster = name, "{e}");
                queue.retry(name, Instant::now() + RETRY);
            }
        }
    }
}

async fn one(cluster: &KubeCluster, name: &str, settings: &Settings) -> Result<Next, PassError> {
    let Some(object) = cluster.object(name).await? else {
        return Ok(Next::Later);
    };
    let now = Time(k8s_openapi::jiff::Timestamp::now());
    // Boxed: its future is large, and this one is part of the loop's.
    Box::pin(pass::run(cluster, object, settings, &now)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retry_waits_and_an_event_overtakes_it() {
        let start = Instant::now();
        let mut queue = Queue::default();
        queue.retry("a".to_owned(), start + RETRY);
        assert_eq!(queue.take(start), None);
        assert_eq!(queue.next_due(), Some(start + RETRY));
        queue.add("a".to_owned());
        assert_eq!(queue.take(start).as_deref(), Some("a"));
        assert_eq!(queue.next_due(), None);
        queue.retry("b".to_owned(), start + RETRY);
        assert_eq!(queue.take(start + RETRY).as_deref(), Some("b"));
    }

    #[test]
    fn names_are_passed_in_the_order_they_came_once_each() {
        let now = Instant::now();
        let mut queue = Queue::default();
        for name in ["b", "a", "b"] {
            queue.add(name.to_owned());
        }
        assert_eq!(queue.take(now).as_deref(), Some("b"));
        queue.add("b".to_owned());
        assert_eq!(queue.take(now).as_deref(), Some("a"));
        assert_eq!(queue.take(now).as_deref(), Some("b"));
        assert_eq!(queue.take(now), None);
    }
}
