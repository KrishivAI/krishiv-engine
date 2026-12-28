// SPDX-License-Identifier: Apache-2.0
//! What one pass does: a pure function of the cluster object, the objects it asks for and the objects that exist.
//! Nothing is remembered between passes, so a restarted operator goes on from what it reads.

use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::{StatefulSet, StatefulSetSpec};
use k8s_openapi::api::core::v1::{ContainerState, ContainerStatus, Pod, Service};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, ObjectMeta, Time};
use kube::ResourceExt;

use crate::crd::{CoordinatorStatus, KrishivCluster, KrishivClusterStatus, ServerEnd};
use crate::objects::{
    ADMIN_PORT, CONNECT_PORT, CONTAINER, COPIED_ANNOTATION, Desired, HASH_ANNOTATION, SpecError,
    VERSION_ANNOTATION, nodes_name, pod_name,
};
use crate::replace::{ReadPod, Replacement, replacement};

/// The condition that is true while the server answers.
pub const READY: &str = "Ready";
/// The condition that is true while the pod is not the one the spec asks for.
pub const UPGRADING: &str = "Upgrading";
/// The condition that is true when somebody has to act.
pub const DEGRADED: &str = "Degraded";

/// Reasons a container waits for that do not pass by themselves.
const STUCK: [&str; 6] = [
    "ImagePullBackOff",
    "ErrImagePull",
    "InvalidImageName",
    "CreateContainerConfigError",
    "CreateContainerError",
    "CrashLoopBackOff",
];

/// The objects that exist under the cluster's names, whoever made them.
#[derive(Debug, Clone, Default)]
pub struct Seen {
    /// The headless Service.
    pub nodes: Option<Service>,
    /// The Service for clients.
    pub client: Option<Service>,
    /// The StatefulSet.
    pub stateful_set: Option<StatefulSet>,
    /// The pod.
    pub pod: Option<Pod>,
}

/// One write. Two of them stop a running server, and both let it drain: a StatefulSet with `replicas: 0`, which
/// `suspend` asks for, and the delete of a pod that the spec asks to be another one. A pod is deleted only in a pass that
/// writes nothing else.
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    /// Create this Service.
    CreateService(Box<Service>),
    /// Replace the Service with this one.
    ReplaceService(Box<Service>),
    /// Create this StatefulSet.
    CreateStatefulSet(Box<StatefulSet>),
    /// Replace the StatefulSet with this one.
    ReplaceStatefulSet(Box<StatefulSet>),
    /// Delete this pod, so that the StatefulSet makes a new one from its template.
    DeletePod {
        /// Its name.
        name: String,
        /// The pod as it was read: another or a changed one is not deleted.
        read: ReadPod,
    },
}

/// When to look at a cluster again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// In a moment: something is on its way out.
    Soon,
    /// At the next event or resync.
    Later,
}

/// What a pass does.
#[derive(Debug, Clone, PartialEq)]
pub struct Decision {
    /// The writes, each to another object.
    pub steps: Vec<Step>,
    /// The status to show.
    pub status: KrishivClusterStatus,
    /// When to look again.
    pub again: Next,
}

/// Decides for `cluster`, which is not being deleted.
#[must_use]
pub fn decide(
    cluster: &KrishivCluster,
    desired: &Result<Desired, SpecError>,
    seen: &Seen,
    now: &Time,
) -> Decision {
    let conflict = conflict(cluster, seen);
    let mut steps = Vec::new();
    let mut again = Next::Later;
    if conflict.is_none() {
        if leaving(seen) {
            again = Next::Soon;
        } else {
            steps = match desired {
                Ok(desired) => {
                    let writes = writes(desired, seen);
                    if writes.is_empty() && !cluster.spec.suspend {
                        replace_pod(cluster, desired, seen).into_iter().collect()
                    } else {
                        writes
                    }
                }
                // `suspend` stops the server also when the rest of the spec is refused.
                Err(_) if cluster.spec.suspend => stop(seen).into_iter().collect(),
                Err(_) => Vec::new(),
            };
        }
    }

    let pod = seen.pod.as_ref().filter(|_| conflict.is_none());
    let name = cluster.name_any();
    let namespace = cluster.namespace().unwrap_or_default();
    let mut status = KrishivClusterStatus {
        observed_generation: cluster.metadata.generation,
        cluster_id: cluster.metadata.uid.clone(),
        endpoint: Some(format!(
            "sc://{name}.{namespace}.svc:{CONNECT_PORT}/;use_ssl=true"
        )),
        coordinators: pod.map(|p| coordinator(cluster, p)).into_iter().collect(),
        last_end: last_end(cluster, seen.pod.as_ref(), conflict.is_some()),
        conditions: Vec::new(),
    };
    let upgrading = match &conflict {
        None => upgrading(cluster, desired.as_ref().ok(), seen),
        Some(_) => (false, "AsExpected".to_owned(), String::new()),
    };
    let refused = desired.as_ref().err();
    let refused = refused.map(|e| (e.reason().to_owned(), e.to_string()));
    let ready = ready(cluster, pod, conflict.as_ref(), refused.as_ref());
    set(&mut status, cluster, now, READY, ready);
    set(&mut status, cluster, now, UPGRADING, upgrading);
    let problem = conflict.or(refused).or_else(|| pod.and_then(stuck));
    let degraded = match problem {
        Some((reason, message)) => (true, reason, message),
        None => (false, "AsExpected".to_owned(), String::new()),
    };
    set(&mut status, cluster, now, DEGRADED, degraded);
    Decision {
        steps,
        status,
        again,
    }
}

/// Shows that the API server refused a write.
pub fn refused(
    status: &mut KrishivClusterStatus,
    cluster: &KrishivCluster,
    now: &Time,
    message: String,
) {
    let refused = (true, "WriteRefused".to_owned(), message);
    set(status, cluster, now, DEGRADED, refused);
}

fn annotation<'a>(meta: &'a ObjectMeta, key: &str) -> Option<&'a String> {
    meta.annotations.as_ref()?.get(key)
}

fn controller(meta: &ObjectMeta) -> Option<&str> {
    let owners = meta.owner_references.as_ref()?;
    let controller = owners.iter().find(|o| o.controller == Some(true))?;
    Some(&controller.uid)
}

/// An object with one of our names that is not ours. It is never changed.
fn conflict(cluster: &KrishivCluster, seen: &Seen) -> Option<(String, String)> {
    let uid = cluster.metadata.uid.as_deref();
    let services = [&seen.nodes, &seen.client];
    let services = services
        .into_iter()
        .flatten()
        .map(|s| ("Service", &s.metadata, uid));
    let set = seen.stateful_set.as_ref();
    let sets = set.map(|s| ("StatefulSet", &s.metadata, uid));
    // Without a StatefulSet the pod is what a deleted one left, and goes away.
    let pod = set.zip(seen.pod.as_ref());
    let pod = pod.filter(|(_, p)| p.metadata.deletion_timestamp.is_none());
    let pod = pod.map(|(s, p)| ("Pod", &p.metadata, s.metadata.uid.as_deref()));
    let (kind, meta, _) = services
        .chain(sets)
        .chain(pod)
        .find(|(_, meta, owner)| owner.is_none() || controller(meta) != *owner)?;
    let name = meta.name.as_deref().unwrap_or_default();
    let message = format!(
        "the {kind} {name} exists and does not belong to this cluster: delete it, or use another cluster name"
    );
    Some(("Conflict".to_owned(), message))
}

/// Whether an object to write is being deleted.
fn leaving(seen: &Seen) -> bool {
    let set = seen.stateful_set.as_ref().map(|s| &s.metadata);
    [&seen.nodes, &seen.client]
        .into_iter()
        .flatten()
        .map(|s| &s.metadata)
        .chain(set)
        .any(|m| m.deletion_timestamp.is_some())
}

fn writes(desired: &Desired, seen: &Seen) -> Vec<Step> {
    let mut steps = Vec::new();
    for (want, have) in [
        (&desired.nodes, &seen.nodes),
        (&desired.client, &seen.client),
    ] {
        match have {
            None => steps.push(Step::CreateService(Box::new(want.clone()))),
            Some(have) if !same(&want.metadata, &have.metadata) => {
                steps.push(Step::ReplaceService(Box::new(Service {
                    metadata: merged(&want.metadata, &have.metadata),
                    spec: want.spec.clone(),
                    status: have.status.clone(),
                })));
            }
            Some(_) => {}
        }
    }
    let want = &desired.stateful_set;
    match &seen.stateful_set {
        None => steps.push(Step::CreateStatefulSet(Box::new(want.clone()))),
        Some(have) if !same(&want.metadata, &have.metadata) || edited(want, have) => {
            steps.push(Step::ReplaceStatefulSet(Box::new(StatefulSet {
                metadata: merged(&want.metadata, &have.metadata),
                spec: want.spec.clone(),
                status: have.status.clone(),
            })));
        }
        Some(_) => {}
    }
    steps
}

/// Whether someone changed the set in a way that stops the server or loses data. The hash is of what the operator wants,
/// so it does not show an edit: `kubectl scale`, a volume that goes with the set, or an update that stops a pod with no
/// regard to its server. A field the API server does not know comes back empty and is not an edit.
fn edited(want: &StatefulSet, have: &StatefulSet) -> bool {
    let (Some(want), Some(have)) = (want.spec.as_ref(), have.spec.as_ref()) else {
        return true;
    };
    let update = |s: &StatefulSetSpec| s.update_strategy.as_ref().and_then(|u| u.type_.clone());
    let deleted = |s: &StatefulSetSpec| {
        let policy = s.persistent_volume_claim_retention_policy.as_ref();
        policy.and_then(|p| p.when_deleted.clone())
    };
    let scaled = |s: &StatefulSetSpec| {
        let policy = s.persistent_volume_claim_retention_policy.as_ref();
        policy.and_then(|p| p.when_scaled.clone())
    };
    let differs = |want: Option<String>, have: Option<String>| have.is_some() && want != have;
    want.replicas != have.replicas
        || differs(update(want), update(have))
        || differs(deleted(want), deleted(have))
        || differs(scaled(want), scaled(have))
}

/// Deletes a pod of an earlier template if it may go now. `seen` holds the StatefulSet with the wanted template. The
/// server gets a SIGTERM and drains; the pod's grace period is the spec's drain time and a margin.
fn replace_pod(cluster: &KrishivCluster, desired: &Desired, seen: &Seen) -> Option<Step> {
    match replacement(desired, seen.stateful_set.as_ref(), seen.pod.as_ref()) {
        Replacement::Delete(read) => Some(Step::DeletePod {
            name: pod_name(&cluster.name_any()),
            read,
        }),
        // The `Upgrading` condition says why, and what to do.
        Replacement::None
        | Replacement::Wait
        | Replacement::Unready
        | Replacement::OperatorOnly => None,
    }
}

/// The StatefulSet as it is, with no pod.
fn stop(seen: &Seen) -> Option<Step> {
    let mut set = seen.stateful_set.clone()?;
    let spec = set.spec.as_mut()?;
    // Scaling down must never delete the volume, whatever was edited by hand.
    let deletes = spec
        .persistent_volume_claim_retention_policy
        .as_ref()
        .is_some_and(|p| p.when_scaled.as_deref() == Some("Delete"));
    if spec.replicas == Some(0) && !deletes {
        return None;
    }
    spec.replicas = Some(0);
    if let Some(policy) = spec.persistent_volume_claim_retention_policy.as_mut() {
        policy.when_scaled = Some("Retain".to_owned());
    }
    Some(Step::ReplaceStatefulSet(Box::new(set)))
}

fn same(want: &ObjectMeta, have: &ObjectMeta) -> bool {
    annotation(want, HASH_ANNOTATION) == annotation(have, HASH_ANNOTATION)
}

/// The metadata of what exists, `resourceVersion` too, with our labels and annotations over it, and without the labels
/// an earlier write copied from the cluster that this one does not.
fn merged(want: &ObjectMeta, have: &ObjectMeta) -> ObjectMeta {
    let over = |have: &Option<BTreeMap<String, String>>,
                want: &Option<BTreeMap<String, String>>| {
        let mut all = have.clone().unwrap_or_default();
        all.extend(want.clone().unwrap_or_default());
        Some(all)
    };
    let (mut labels, mut annotations) = (have.labels.clone(), have.annotations.clone());
    if let Some(keys) = annotations
        .as_mut()
        .and_then(|a| a.remove(COPIED_ANNOTATION))
    {
        for key in keys.split(',') {
            labels.as_mut().and_then(|l| l.remove(key));
        }
    }
    ObjectMeta {
        labels: over(&labels, &want.labels),
        annotations: over(&annotations, &want.annotations),
        ..have.clone()
    }
}

type State = (bool, String, String);

fn coordinator(cluster: &KrishivCluster, pod: &Pod) -> CoordinatorStatus {
    let name = pod.name_any();
    let nodes = nodes_name(&cluster.name_any());
    let namespace = cluster.namespace().unwrap_or_default();
    let address = |port: i32| format!("{name}.{nodes}.{namespace}.svc:{port}");
    let process = process(pod);
    let ready = condition(pod, "Ready").filter(|_| answers(pod));
    let first = process.as_ref().and_then(|p| ready_at(cluster, p));
    CoordinatorStatus {
        version: annotation(&pod.metadata, VERSION_ANNOTATION).cloned(),
        ready: ready.is_some(),
        ready_at: first.or_else(|| ready?.last_transition_time.clone()),
        process,
        connect_address: address(CONNECT_PORT),
        admin_address: address(ADMIN_PORT),
        name,
    }
}

/// The state of the server's container.
fn server(pod: &Pod) -> Option<&ContainerStatus> {
    let mut containers = pod.status.as_ref()?.container_statuses.iter().flatten();
    containers.find(|c| c.name == CONTAINER)
}

/// Which run of the server the pod holds now. A container that restarts keeps the pod's UID, so its count is
/// part of it.
fn process(pod: &Pod) -> Option<String> {
    let server = server(pod)?;
    server.state.as_ref()?.running.as_ref()?;
    let uid = pod.metadata.uid.as_ref()?;
    Some(format!("{uid}/{}", server.restart_count))
}

/// When `process` first answered, as the status written before says. The pod only has the time of its last change.
fn ready_at(cluster: &KrishivCluster, process: &str) -> Option<Time> {
    let old = cluster.status.as_ref()?;
    let mut running = old.coordinators.iter();
    if let Some(run) = running.find(|c| c.process.as_deref() == Some(process)) {
        return run.ready_at.clone();
    }
    let ended = old.last_end.as_ref().filter(|e| e.process == process)?;
    ended.ready_at.clone()
}

/// The last end the pod shows, else that of a run that went away with its pod, else the one shown before: a new pod
/// knows nothing of the one it replaced. Under a conflict the pod says nothing about this cluster.
fn last_end(cluster: &KrishivCluster, pod: Option<&Pod>, conflict: bool) -> Option<ServerEnd> {
    let before = || cluster.status.as_ref()?.last_end.clone();
    if conflict {
        return before();
    }
    let seen = pod.and_then(|pod| {
        let server = server(pod)?;
        let ended = |state: Option<&ContainerState>| state?.terminated.clone();
        // The restart count rises when the next container starts: until then it still numbers the run that ended.
        let next_runs = server.state.as_ref().is_some_and(|s| s.running.is_some());
        let (end, run) = match ended(server.state.as_ref()) {
            Some(end) => (end, server.restart_count),
            None => {
                let before = server.restart_count - i32::from(next_runs);
                (ended(server.last_state.as_ref())?, before.max(0))
            }
        };
        let process = format!("{}/{run}", pod.metadata.uid.as_ref()?);
        Some(ServerEnd {
            started_at: end.started_at,
            ready_at: ready_at(cluster, &process),
            finished_at: end.finished_at,
            exit_code: Some(end.exit_code),
            reason: end.reason,
            process,
        })
    });
    seen.or_else(|| lost_run(cluster, pod)).or_else(before)
}

/// The end of the run in the status written before when its pod is gone and nobody saw how it ended, for example with
/// its node. Only the pod's UID tells: in the same pod the run may still go on.
fn lost_run(cluster: &KrishivCluster, pod: Option<&Pod>) -> Option<ServerEnd> {
    let old = cluster.status.as_ref()?;
    let process = old.coordinators.iter().find_map(|c| c.process.clone())?;
    let (uid, _) = process.split_once('/')?;
    let known = old.last_end.as_ref().is_some_and(|e| e.process == process);
    if known || pod.is_some_and(|p| p.metadata.uid.as_deref() == Some(uid)) {
        return None;
    }
    Some(ServerEnd {
        started_at: None,
        ready_at: ready_at(cluster, &process),
        finished_at: None,
        exit_code: None,
        reason: None,
        process,
    })
}

/// Whether the pod is ready and stays.
pub(crate) fn answers(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_none()
        && condition(pod, "Ready").is_some_and(|c| c.status == "True")
}

type Problem = (String, String);

fn ready(
    cluster: &KrishivCluster,
    pod: Option<&Pod>,
    conflict: Option<&Problem>,
    refused: Option<&Problem>,
) -> State {
    let state = |ready, reason: &str, message: String| (ready, reason.to_owned(), message);
    if let Some((reason, message)) = conflict {
        return state(false, reason, message.clone());
    }
    if cluster.spec.suspend {
        return match pod {
            Some(_) => state(false, "Stopping", "the server is stopping".to_owned()),
            None => {
                let why = cluster.spec.suspend_reason.as_ref();
                let why = why.map(|w| format!(" ({w})")).unwrap_or_default();
                let message = format!("the server is stopped{why} and its volume is kept");
                state(false, "Suspended", message)
            }
        };
    }
    if pod.is_some_and(answers) {
        return state(true, "PodReady", String::new());
    }
    if let Some((reason, message)) = refused {
        return state(false, reason, message.clone());
    }
    let gated = pod.and_then(|p| condition(p, "PodScheduled"));
    if gated.is_some_and(|c| c.reason.as_deref() == Some("SchedulingGated")) {
        let message =
            "the pod waits in a queue: a scheduling gate, such as that of Kueue, holds it";
        return state(false, "Queued", message.to_owned());
    }
    let message = format!(
        "waiting for the pod {}; it does not start before these exist: {}",
        pod_name(&cluster.name_any()),
        needs(cluster).join(", ")
    );
    state(false, "Starting", message)
}

/// The Secrets and the ConfigMap that the pod mounts or reads, for a message.
fn needs(cluster: &KrishivCluster) -> Vec<String> {
    let spec = &cluster.spec;
    let secret = |name: &String| format!("the Secret {name}");
    let auth = spec.auth_secret.iter();
    let auth = auth.map(|s| format!("the key {} in the Secret {}", s.key, s.name));
    let secrets = spec.trust_secret.iter().chain(&spec.member_token_secret);
    let settings = spec.settings_config_map.iter();
    auth.chain(secrets.chain(&spec.environment_secrets).map(secret))
        .chain(settings.map(|name| format!("the ConfigMap {name}")))
        .collect()
}

/// Whether the pod is not the wanted one, and what happens to it: the same answer that [`replace_pod`] acts on.
fn upgrading(cluster: &KrishivCluster, desired: Option<&Desired>, seen: &Seen) -> State {
    let state = |reason: &str, message: String| (true, reason.to_owned(), message);
    let name = pod_name(&cluster.name_any());
    let desired = desired.filter(|_| !cluster.spec.suspend);
    let set = seen.stateful_set.as_ref();
    match desired.map(|d| replacement(d, set, seen.pod.as_ref())) {
        None | Some(Replacement::None) => (false, "AsExpected".to_owned(), String::new()),
        Some(Replacement::Wait | Replacement::Delete(_)) => state(
            "ReplacingPod",
            format!("the pod {name} is from an earlier spec and is being replaced"),
        ),
        Some(Replacement::Unready) => state(
            "PodNotReady",
            format!(
                "the pod {name} is from an earlier spec and is replaced once its server is ready, because it may still \
                 run queries: delete the pod to apply the new spec now"
            ),
        ),
        Some(Replacement::OperatorOnly) => state(
            "PodOutdated",
            format!(
                "this version of the operator makes another pod from the same spec, and the server goes on in the old \
                 one: delete the pod {name} to replace it, or it is replaced with the next change of the spec"
            ),
        ),
    }
}

fn condition<'a>(pod: &'a Pod, kind: &str) -> Option<&'a k8s_openapi::api::core::v1::PodCondition> {
    let conditions = pod.status.as_ref()?.conditions.as_ref()?;
    conditions.iter().find(|c| c.type_ == kind)
}

/// Why the pod does not start by itself.
fn stuck(pod: &Pod) -> Option<(String, String)> {
    let containers = pod.status.as_ref()?.container_statuses.iter().flatten();
    let mut waiting = containers.filter_map(|c| c.state.as_ref()?.waiting.as_ref());
    let container = waiting.find_map(|w| {
        let reason = w.reason.clone().filter(|r| STUCK.contains(&r.as_str()))?;
        Some((reason, w.message.clone().unwrap_or_default()))
    });
    container.or_else(|| {
        let scheduled = condition(pod, "PodScheduled").filter(|c| c.status == "False")?;
        let reason = scheduled.reason.clone().filter(|r| r == "Unschedulable")?;
        Some((reason, scheduled.message.clone().unwrap_or_default()))
    })
}

/// Sets one condition. Its transition time is the old one unless its status changed.
fn set(
    status: &mut KrishivClusterStatus,
    cluster: &KrishivCluster,
    now: &Time,
    kind: &str,
    (on, reason, message): State,
) {
    let value = if on { "True" } else { "False" };
    let old = cluster.status.iter().flat_map(|s| &s.conditions);
    let since = old
        .filter(|c| c.type_ == kind && c.status == value)
        .map(|c| c.last_transition_time.clone())
        .next();
    status.conditions.retain(|c| c.type_ != kind);
    status.conditions.push(Condition {
        type_: kind.to_owned(),
        status: value.to_owned(),
        reason,
        message,
        observed_generation: cluster.metadata.generation,
        last_transition_time: since.unwrap_or_else(|| now.clone()),
    });
}

#[cfg(test)]
pub(crate) mod tests {
    use k8s_openapi::api::apps::v1::StatefulSetPersistentVolumeClaimRetentionPolicy;
    use k8s_openapi::jiff::Timestamp;
    use serde_json::{Value, json};

    use super::*;
    use crate::objects::desired;
    use crate::objects::tests::{cluster, elsewhere, settings};

    pub(crate) fn at(second: i64) -> Time {
        Time(Timestamp::from_second(second).unwrap())
    }

    /// Everything as it is after the writes for `cluster`, with a pod in `status`.
    pub(crate) fn settled(cluster: &KrishivCluster, status: Value) -> Seen {
        let mut all = desired(cluster, &settings()).unwrap();
        all.stateful_set.metadata.uid = Some("uid-set".to_owned());
        all.stateful_set.metadata.resource_version = Some("5".to_owned());
        let template = all.stateful_set.spec.clone().unwrap().template;
        let mut pod = Pod {
            metadata: template.metadata.unwrap(),
            spec: template.spec,
            status: Some(serde_json::from_value(status).unwrap()),
        };
        pod.metadata.name = Some("a-0".to_owned());
        pod.metadata.uid = Some("uid-pod".to_owned());
        pod.metadata.owner_references = Some(vec![
            serde_json::from_value(json!({
                "apiVersion": "apps/v1", "kind": "StatefulSet", "name": "a", "uid": "uid-set", "controller": true,
            }))
            .unwrap(),
        ]);
        Seen {
            nodes: Some(all.nodes),
            client: Some(all.client),
            stateful_set: Some(all.stateful_set),
            pod: Some(pod),
        }
    }

    pub(crate) fn up() -> Value {
        json!({
            "conditions": [{"type": "Ready", "status": "True"}],
            "containerStatuses": [{
                "name": "krishiv", "image": "i", "imageID": "", "ready": true, "started": true, "restartCount": 2,
                "state": {"running": {}},
            }],
        })
    }

    fn run(cluster: &KrishivCluster, seen: &Seen) -> Decision {
        decide(cluster, &desired(cluster, &settings()), seen, &at(100))
    }

    fn shown<'a>(status: &'a KrishivClusterStatus, kind: &str) -> (&'a str, &'a str) {
        let mut conditions = status.conditions.iter();
        let c = conditions.find(|c| c.type_ == kind).unwrap();
        (&c.status, &c.reason)
    }

    #[test]
    fn a_new_cluster_gets_its_three_objects() {
        let cluster = cluster();
        let d = run(&cluster, &Seen::default());
        let all = desired(&cluster, &settings()).unwrap();
        let steps = [
            Step::CreateService(Box::new(all.nodes)),
            Step::CreateService(Box::new(all.client)),
            Step::CreateStatefulSet(Box::new(all.stateful_set)),
        ];
        assert_eq!(d.steps, steps);
        assert_eq!(shown(&d.status, READY), ("False", "Starting"));
        assert_eq!(d.status.coordinators, []);
        assert_eq!(d.status.cluster_id.as_deref(), Some("uid-a"));
        assert_eq!(d.status.observed_generation, Some(3));
    }

    #[test]
    fn a_settled_cluster_is_ready_and_nothing_is_written() {
        let cluster = cluster();
        let d = run(&cluster, &settled(&cluster, up()));
        assert_eq!(d.steps, []);
        assert_eq!(d.again, Next::Later);
        assert_eq!(shown(&d.status, READY), ("True", "PodReady"));
        assert_eq!(shown(&d.status, UPGRADING), ("False", "AsExpected"));
        assert_eq!(shown(&d.status, DEGRADED), ("False", "AsExpected"));
        let coordinator = CoordinatorStatus {
            name: "a-0".to_owned(),
            version: Some("0.4.0".to_owned()),
            process: Some("uid-pod/2".to_owned()),
            ready: true,
            ready_at: None,
            connect_address: "a-0.a-nodes.team.svc:15002".to_owned(),
            admin_address: "a-0.a-nodes.team.svc:8080".to_owned(),
        };
        assert_eq!(d.status.coordinators, [coordinator]);
        let endpoint = "sc://a.team.svc:15002/;use_ssl=true";
        assert_eq!(d.status.endpoint.as_deref(), Some(endpoint));
    }

    /// Stopping a server must not delete its volume, whatever the set it replaces says.
    #[test]
    fn a_stop_keeps_the_volume_of_a_set_that_deletes_it_when_scaled() {
        let mut cluster = cluster();
        let mut seen = settled(&cluster, up());
        let spec = seen.stateful_set.as_mut().unwrap().spec.as_mut().unwrap();
        let policy = spec.persistent_volume_claim_retention_policy.as_mut();
        policy.unwrap().when_scaled = Some("Delete".to_owned());
        cluster.spec.suspend = true;
        for replicas in [1, 0] {
            let spec = seen.stateful_set.as_mut().unwrap().spec.as_mut();
            spec.unwrap().replicas = Some(replicas);
            let d = run(&cluster, &seen);
            let [Step::ReplaceStatefulSet(set)] = d.steps.as_slice() else {
                panic!("{:?}", d.steps);
            };
            let spec = set.spec.as_ref().unwrap();
            assert_eq!(spec.replicas, Some(0));
            let policy = spec.persistent_volume_claim_retention_policy.as_ref();
            assert_eq!(policy.unwrap().when_scaled.as_deref(), Some("Retain"));
        }
    }

    #[test]
    fn suspend_scales_to_zero_and_keeps_what_others_added() {
        let mut cluster = cluster();
        let mut seen = settled(&cluster, up());
        let set = seen.stateful_set.as_mut().unwrap();
        let labels = set.metadata.labels.as_mut().unwrap();
        labels.insert("team".to_owned(), "x".to_owned());
        cluster.spec.suspend = true;
        let d = run(&cluster, &seen);
        let [Step::ReplaceStatefulSet(set)] = d.steps.as_slice() else {
            panic!("{:?}", d.steps);
        };
        assert_eq!(set.spec.as_ref().unwrap().replicas, Some(0));
        assert_eq!(set.metadata.resource_version.as_deref(), Some("5"));
        assert_eq!(set.metadata.labels.as_ref().unwrap()["team"], "x");
        assert_eq!(shown(&d.status, READY), ("False", "Stopping"));

        let mut stopped = settled(&cluster, up());
        stopped.pod = None;
        cluster.spec.suspend_reason = Some("IdleStop".to_owned());
        let d = run(&cluster, &stopped);
        assert_eq!(d.steps, []);
        assert_eq!(shown(&d.status, READY), ("False", "Suspended"));
        assert!(d.status.conditions[0].message.contains("(IdleStop)"));
        assert_eq!(shown(&d.status, DEGRADED), ("False", "AsExpected"));
    }

    #[test]
    fn a_scaled_set_is_scaled_back() {
        let cluster = cluster();
        let mut seen = settled(&cluster, up());
        let set = seen.stateful_set.as_mut().unwrap();
        set.spec.as_mut().unwrap().replicas = Some(3);
        assert_eq!(run(&cluster, &seen).steps.len(), 1);
    }

    #[test]
    fn an_edit_that_risks_the_volume_or_the_server_is_undone() {
        type Edit = fn(&mut StatefulSetSpec);
        fn policy(s: &mut StatefulSetSpec) -> &mut StatefulSetPersistentVolumeClaimRetentionPolicy {
            s.persistent_volume_claim_retention_policy.as_mut().unwrap()
        }
        let edits: [(Edit, usize); 5] = [
            (
                |s| s.update_strategy.as_mut().unwrap().type_ = Some("RollingUpdate".to_owned()),
                1,
            ),
            (|s| policy(s).when_deleted = Some("Delete".to_owned()), 1),
            (|s| policy(s).when_scaled = Some("Delete".to_owned()), 1),
            // An API server that does not know the field: writing it again would never end.
            (|s| s.persistent_volume_claim_retention_policy = None, 0),
            (|_| (), 0),
        ];
        for (i, (edit, steps)) in edits.into_iter().enumerate() {
            let cluster = cluster();
            let mut seen = settled(&cluster, up());
            edit(seen.stateful_set.as_mut().unwrap().spec.as_mut().unwrap());
            assert_eq!(run(&cluster, &seen).steps.len(), steps, "edit {i}");
        }
    }

    #[test]
    fn a_new_version_is_written_before_the_running_pod_is_deleted() {
        let mut cluster = cluster();
        let seen = settled(&cluster, up());
        cluster.spec.version = "0.4.1".to_owned();
        let d = run(&cluster, &seen);
        assert!(matches!(d.steps.as_slice(), [Step::ReplaceStatefulSet(_)]));
        assert_eq!(shown(&d.status, UPGRADING), ("True", "ReplacingPod"));
        assert_eq!(shown(&d.status, READY), ("True", "PodReady"));
        assert_eq!(d.status.coordinators[0].version.as_deref(), Some("0.4.0"));
    }

    /// What exists after an upgrade to 0.4.1 is written, with the pod of 0.4.0 in `status`.
    fn upgraded(status: Value) -> (KrishivCluster, Seen) {
        let mut cluster = cluster();
        let old = settled(&cluster, status);
        cluster.spec.version = "0.4.1".to_owned();
        let mut seen = settled(&cluster, up());
        seen.pod = old.pod;
        seen.pod.as_mut().unwrap().metadata.resource_version = Some("7".to_owned());
        let set = seen.stateful_set.as_mut().unwrap();
        set.metadata.generation = Some(2);
        let status = json!({"replicas": 1, "observedGeneration": 2});
        set.status = Some(serde_json::from_value(status).unwrap());
        (cluster, seen)
    }

    #[test]
    fn an_outdated_pod_is_deleted_if_its_server_is_ready_or_has_not_started() {
        for status in [json!({}), up()] {
            let (cluster, seen) = upgraded(status);
            let d = run(&cluster, &seen);
            let read = ReadPod {
                uid: "uid-pod".to_owned(),
                resource_version: "7".to_owned(),
            };
            let name = "a-0".to_owned();
            assert_eq!(d.steps, [Step::DeletePod { name, read }]);
            assert_eq!(shown(&d.status, UPGRADING), ("True", "ReplacingPod"));
        }
    }

    #[test]
    fn a_server_that_started_and_is_not_ready_is_left_running() {
        let mut status = up();
        status["conditions"][0]["status"] = json!("False");
        let (cluster, seen) = upgraded(status);
        let d = run(&cluster, &seen);
        assert_eq!(d.steps, []);
        assert_eq!(shown(&d.status, UPGRADING), ("True", "PodNotReady"));
    }

    /// A new operator writes its template, and then leaves the server running.
    #[test]
    fn an_operator_upgrade_stops_no_server() {
        let cluster = cluster();
        let mut seen = settled(&cluster, up());
        let wanted = desired(&cluster, &elsewhere());
        let first = decide(&cluster, &wanted, &seen, &at(100));
        assert!(matches!(
            first.steps.as_slice(),
            [Step::ReplaceStatefulSet(_)]
        ));
        let mut set = wanted.as_ref().unwrap().stateful_set.clone();
        set.metadata.uid = Some("uid-set".to_owned());
        set.metadata.generation = Some(2);
        let status = json!({"replicas": 1, "observedGeneration": 2});
        set.status = Some(serde_json::from_value(status).unwrap());
        seen.stateful_set = Some(set);
        seen.pod.as_mut().unwrap().metadata.resource_version = Some("7".to_owned());
        let second = decide(&cluster, &wanted, &seen, &at(100));
        assert_eq!(second.steps, []);
        for d in [first, second] {
            assert_eq!(shown(&d.status, UPGRADING), ("True", "PodOutdated"));
            assert_eq!(shown(&d.status, READY), ("True", "PodReady"));
        }
    }

    #[test]
    fn no_pod_is_deleted_with_another_write_a_refused_spec_a_conflict_or_suspend() {
        for pod_status in [json!({}), up()] {
            let (cluster, all) = upgraded(pod_status);
            let deletes = |cluster: &KrishivCluster, seen: &Seen| {
                let steps = run(cluster, seen).steps;
                steps.iter().any(|s| matches!(s, Step::DeletePod { .. }))
            };
            assert!(deletes(&cluster, &all));
            let mut seen = all.clone();
            seen.client = None;
            assert!(!deletes(&cluster, &seen));
            let mut seen = all.clone();
            seen.pod.as_mut().unwrap().metadata.owner_references = None;
            assert!(!deletes(&cluster, &seen));
            let mut refused = cluster.clone();
            refused.spec.settings = [("krishiv.auth.x".to_owned(), "y".to_owned())].into();
            assert!(!deletes(&refused, &all));
            let mut stopped = cluster;
            stopped.spec.suspend = true;
            let mut seen = all;
            let set = seen.stateful_set.as_mut().unwrap();
            let stopped_set = desired(&stopped, &settings()).unwrap().stateful_set;
            set.metadata.annotations = stopped_set.metadata.annotations;
            set.spec = stopped_set.spec;
            assert_eq!(run(&stopped, &seen).steps, []);
        }
    }

    #[test]
    fn a_server_that_does_not_run_has_no_process() {
        let cluster = cluster();
        let mut status = up();
        status["containerStatuses"][0]["state"] = json!({"terminated": {"exitCode": 1}});
        status["conditions"][0]["status"] = json!("False");
        let d = run(&cluster, &settled(&cluster, status));
        assert_eq!(d.status.coordinators[0].process, None);
        assert!(!d.status.coordinators[0].ready);
    }

    #[test]
    fn a_label_that_is_no_longer_copied_is_taken_off() {
        let mut settings = settings();
        settings.copied_labels = ["copied/team".to_owned()].into_iter().collect();
        let mut cluster = cluster();
        cluster
            .labels_mut()
            .insert("copied/team".to_owned(), "a".to_owned());
        let mut have = desired(&cluster, &settings).unwrap().client.metadata;
        let labels = have.labels.as_mut().unwrap();
        labels.insert("set/by-hand".to_owned(), "b".to_owned());
        cluster.labels_mut().remove("copied/team");
        let want = desired(&cluster, &settings).unwrap().client.metadata;

        assert!(!same(&want, &have));
        let written = merged(&want, &have);
        let labels = written.labels.unwrap();
        assert_eq!(labels.get("copied/team"), None);
        assert_eq!(labels.get("set/by-hand").map(String::as_str), Some("b"));
        assert_eq!(written.annotations.unwrap().get(COPIED_ANNOTATION), None);
    }

    #[test]
    fn a_waiting_container_still_numbers_the_run_that_ended() {
        let cluster = cluster();
        let terminated = json!({"terminated": {"exitCode": 1}});
        for (state, process) in [
            (
                json!({"waiting": {"reason": "CrashLoopBackOff"}}),
                "uid-pod/2",
            ),
            (json!({"running": {}}), "uid-pod/1"),
        ] {
            let mut status = up();
            status["containerStatuses"][0]["state"] = state;
            status["containerStatuses"][0]["lastState"] = terminated.clone();
            let d = run(&cluster, &settled(&cluster, status));
            assert_eq!(d.status.last_end.unwrap().process, process);
        }
    }

    #[test]
    fn the_last_end_describes_the_run_before_this_one() {
        let mut cluster = cluster();
        let mut pass = |status: Option<Value>, uid: &str| {
            let mut seen = settled(&cluster, status.clone().unwrap_or_else(up));
            seen.pod.as_mut().unwrap().metadata.uid = Some(uid.to_owned());
            if status.is_none() {
                seen.pod = None;
            }
            let shown = run(&cluster, &seen).status;
            cluster.status = Some(shown.clone());
            shown
        };
        let time = |t: &str| Some(Time(t.parse().unwrap()));
        let ready = |on: &str, since: &str| json!([{"type": "Ready", "status": on, "lastTransitionTime": since}]);

        let mut first = up();
        first["conditions"] = ready("True", "2026-12-23T10:01:00Z");
        let shown = pass(Some(first.clone()), "uid-1");
        assert_eq!(shown.coordinators[0].ready_at, time("2026-12-23T10:01:00Z"));
        assert_eq!(shown.last_end, None);

        // It drains: the pod's own time is now that of the change to "not ready".
        first["conditions"] = ready("False", "2026-12-23T11:00:00Z");
        let shown = pass(Some(first.clone()), "uid-1");
        assert!(!shown.coordinators[0].ready);
        assert_eq!(shown.coordinators[0].ready_at, time("2026-12-23T10:01:00Z"));

        let terminated = json!({"terminated": {
            "exitCode": 137, "reason": "OOMKilled",
            "startedAt": "2026-12-23T10:00:00Z", "finishedAt": "2026-12-23T11:02:00Z",
        }});
        let end = ServerEnd {
            process: "uid-1/2".to_owned(),
            started_at: time("2026-12-23T10:00:00Z"),
            ready_at: time("2026-12-23T10:01:00Z"),
            finished_at: time("2026-12-23T11:02:00Z"),
            exit_code: Some(137),
            reason: Some("OOMKilled".to_owned()),
        };
        let mut ended = first.clone();
        ended["containerStatuses"][0]["state"] = terminated.clone();
        let shown = pass(Some(ended), "uid-1");
        assert_eq!(shown.coordinators[0].process, None);
        assert_eq!(shown.coordinators[0].ready_at, None);
        assert_eq!(shown.last_end.as_ref(), Some(&end));

        let mut restarted = first;
        restarted["containerStatuses"][0]["restartCount"] = json!(3);
        restarted["containerStatuses"][0]["lastState"] = terminated;
        let shown = pass(Some(restarted), "uid-1");
        assert_eq!(shown.coordinators[0].process.as_deref(), Some("uid-1/3"));
        assert_eq!(shown.coordinators[0].ready_at, None);
        assert_eq!(shown.last_end.as_ref(), Some(&end));

        // The next run goes away with its pod, and nobody saw its end.
        let lost = |process: &str, ready_at| ServerEnd {
            process: process.to_owned(),
            started_at: None,
            ready_at,
            finished_at: None,
            exit_code: None,
            reason: None,
        };
        let end = lost("uid-1/3", None);
        assert_eq!(pass(None, "").last_end.as_ref(), Some(&end));
        // Without a pod, and with a new one that has no end of its own, it stays.
        assert_eq!(pass(None, "").last_end.as_ref(), Some(&end));
        let mut second = up();
        second["conditions"] = ready("True", "2026-12-23T12:00:00Z");
        let shown = pass(Some(second.clone()), "uid-2");
        assert_eq!(shown.last_end.as_ref(), Some(&end));

        // Another pod took its place between two passes.
        let shown = pass(Some(second), "uid-3");
        let end = lost(
            shown.last_end.as_ref().map_or("", |e| &e.process),
            time("2026-12-23T12:00:00Z"),
        );
        assert!(end.process.starts_with("uid-2/"));
        assert_eq!(shown.last_end, Some(end));
    }

    #[test]
    fn a_pod_behind_a_scheduling_gate_is_queued() {
        let cluster = cluster();
        let gated = json!({"conditions": [
            {"type": "PodScheduled", "status": "False", "reason": "SchedulingGated", "message": "gated"},
        ]});
        let status = run(&cluster, &settled(&cluster, gated)).status;
        assert_eq!(shown(&status, READY), ("False", "Queued"));
        assert_eq!(shown(&status, DEGRADED), ("False", "AsExpected"));
    }

    #[test]
    fn nothing_is_written_while_another_owners_object_has_a_name() {
        let cluster = cluster();
        let all = settled(&cluster, up());
        let foreign = |change: &dyn Fn(&mut Seen)| {
            let mut seen = all.clone();
            // Something to write, so that writing nothing means something.
            seen.nodes = None;
            change(&mut seen);
            let d = run(&cluster, &seen);
            assert_eq!(d.steps, []);
            assert_eq!(shown(&d.status, DEGRADED), ("True", "Conflict"));
            assert_eq!(shown(&d.status, READY), ("False", "Conflict"));
            // A pod may still run, so a stopped cluster does not claim to be stopped.
            let mut stopped = cluster.clone();
            stopped.spec.suspend = true;
            let d = run(&stopped, &seen);
            assert_eq!(d.steps, []);
            assert_eq!(shown(&d.status, READY), ("False", "Conflict"));
        };
        foreign(&|s| s.client.as_mut().unwrap().metadata.owner_references = None);
        foreign(&|s| s.stateful_set.as_mut().unwrap().metadata.owner_references = None);
        foreign(&|s| s.pod.as_mut().unwrap().metadata.owner_references = None);
        // An earlier cluster of the same name is another owner.
        foreign(&|s| {
            let owners = &mut s.client.as_mut().unwrap().metadata.owner_references;
            owners.as_mut().unwrap()[0].uid = "uid-old".to_owned();
        });
    }

    #[test]
    fn an_object_being_deleted_is_waited_for() {
        let mut cluster = cluster();
        let mut seen = settled(&cluster, up());
        let set = seen.stateful_set.as_mut().unwrap();
        set.metadata.deletion_timestamp = Some(at(1));
        cluster.spec.version = "0.4.1".to_owned();
        let d = run(&cluster, &seen);
        assert_eq!((d.steps, d.again), (vec![], Next::Soon));
    }

    #[test]
    fn a_refused_setting_leaves_the_server_running() {
        let mut cluster = cluster();
        let seen = settled(&cluster, up());
        cluster.spec.settings = [("krishiv.auth.x".to_owned(), "y".to_owned())].into();
        let d = run(&cluster, &seen);
        assert_eq!(d.steps, []);
        assert_eq!(shown(&d.status, DEGRADED), ("True", "InvalidSpec"));
        assert_eq!(shown(&d.status, READY), ("True", "PodReady"));

        let d = run(&cluster, &Seen::default());
        assert_eq!(d.steps, []);
        assert_eq!(shown(&d.status, READY), ("False", "InvalidSpec"));
    }

    #[test]
    fn suspend_stops_a_server_whose_new_spec_is_refused() {
        let mut cluster = cluster();
        let mut seen = settled(&cluster, up());
        cluster.spec.settings = [("krishiv.auth.x".to_owned(), "y".to_owned())].into();
        cluster.spec.suspend = true;
        let d = run(&cluster, &seen);
        let mut want = seen.stateful_set.clone().unwrap();
        want.spec.as_mut().unwrap().replicas = Some(0);
        assert_eq!(d.steps, [Step::ReplaceStatefulSet(Box::new(want.clone()))]);
        assert_eq!(shown(&d.status, READY), ("False", "Stopping"));

        seen.stateful_set = Some(want);
        seen.pod = None;
        let d = run(&cluster, &seen);
        assert_eq!(d.steps, []);
        assert_eq!(shown(&d.status, READY), ("False", "Suspended"));
        assert_eq!(shown(&d.status, DEGRADED), ("True", "InvalidSpec"));
        assert_eq!(run(&cluster, &Seen::default()).steps, []);
    }

    #[test]
    fn a_pod_that_cannot_start_says_why() {
        let cluster = cluster();
        let degraded = |status| {
            let d = run(&cluster, &settled(&cluster, status));
            let mut conditions = d.status.conditions.into_iter();
            let c = conditions.find(|c| c.type_ == DEGRADED).unwrap();
            (c.status, c.reason, c.message)
        };
        let waiting = |reason: &str| {
            json!({"containerStatuses": [{
                "name": "krishiv", "image": "i", "imageID": "", "ready": false, "restartCount": 0,
                "state": {"waiting": {"reason": reason, "message": "why"}},
            }]})
        };
        let text = |a: &str, b: &str, c: &str| (a.to_owned(), b.to_owned(), c.to_owned());
        assert_eq!(
            degraded(waiting("ImagePullBackOff")),
            text("True", "ImagePullBackOff", "why")
        );
        assert_eq!(
            degraded(waiting("ContainerCreating")),
            text("False", "AsExpected", "")
        );
        let unscheduled = json!({"conditions": [
            {"type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": "no node"},
        ]});
        assert_eq!(
            degraded(unscheduled),
            text("True", "Unschedulable", "no node")
        );
    }

    #[test]
    fn a_transition_time_changes_only_with_the_status() {
        let mut cluster = cluster();
        let mut old = run(&cluster, &Seen::default()).status;
        for c in &mut old.conditions {
            c.last_transition_time = at(1);
        }
        cluster.status = Some(old);
        let d = run(&cluster, &settled(&cluster, up()));
        let since = |kind: &str| {
            let mut conditions = d.status.conditions.iter();
            let found = conditions.find(|c| c.type_ == kind).unwrap();
            found.last_transition_time.clone()
        };
        assert_eq!(since(READY), at(100));
        assert_eq!(since(DEGRADED), at(1));
    }
}
