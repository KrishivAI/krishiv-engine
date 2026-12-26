// SPDX-License-Identifier: Apache-2.0
//! Whether the running pod has to give way to a new one, and whether it may: the first half of a resize or an upgrade.
//! A pod with a started server goes only when the spec asks for another one, and only while it is ready.
//! The StatefulSet's update strategy is `OnDelete`, so a new pod comes only after the old one is deleted, and the
//! volume stays.

use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::Pod;

use crate::decide::answers;
use crate::objects::{CONTAINER, Desired, SPEC_ANNOTATION, TEMPLATE_ANNOTATION};

/// The pod as it was read. A delete that names both fails if the pod is another one or has changed since, for example
/// because its server has started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadPod {
    /// Its UID.
    pub uid: String,
    /// Its `resourceVersion`.
    pub resource_version: String,
}

/// What the pod needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Replacement {
    /// Nothing: it was made from the wanted template, or there is none.
    None,
    /// To wait: it is on its way out, or the StatefulSet's controller has not seen the new template yet and could make
    /// the old pod again.
    Wait,
    /// To be left alone until it is ready: its server has started and may still hold queries, for example because it
    /// drains already.
    Unready,
    /// To be left alone: the spec asks for the same as before and only the operator's own part of the template is new,
    /// so nobody asked for the server to be stopped.
    OperatorOnly,
    /// To be deleted now. A ready server drains when it is told to stop, within the pod's grace period. One that has
    /// not started has nothing to drain, which is also the way back from a version that does not start.
    Delete(ReadPod),
}

/// Compares `pod` with the pod that `desired` asks for. `set` is the StatefulSet as read. A caller deletes the pod only
/// if `set` holds the wanted template.
#[must_use]
pub fn replacement(desired: &Desired, set: Option<&StatefulSet>, pod: Option<&Pod>) -> Replacement {
    let Some(pod) = pod else {
        return Replacement::None;
    };
    let annotations = pod.metadata.annotations.as_ref();
    let made_from = |key: &str| annotations.and_then(|a| a.get(key));
    if made_from(TEMPLATE_ANNOTATION) == Some(&desired.template_hash) {
        return Replacement::None;
    }
    if pod.metadata.deletion_timestamp.is_some() {
        return Replacement::Wait;
    }
    if server_started(pod) {
        // A pod that does not say what it was made from is not stopped on a guess.
        if made_from(SPEC_ANNOTATION).is_none_or(|hash| *hash == desired.spec_hash) {
            return Replacement::OperatorOnly;
        }
        if !answers(pod) {
            return Replacement::Unready;
        }
    }
    let (Some(uid), Some(resource_version), true) = (
        pod.metadata.uid.clone(),
        pod.metadata.resource_version.clone(),
        set.is_some_and(seen_by_controller),
    ) else {
        return Replacement::Wait;
    };
    Replacement::Delete(ReadPod {
        uid,
        resource_version,
    })
}

fn seen_by_controller(set: &StatefulSet) -> bool {
    let observed = set.status.as_ref().and_then(|s| s.observed_generation);
    observed
        .zip(set.metadata.generation)
        .is_some_and(|(observed, latest)| observed >= latest)
}

/// Whether the server runs and has passed its startup probe since. Before that it has served nothing.
fn server_started(pod: &Pod) -> bool {
    let status = pod.status.as_ref();
    let mut containers = status
        .and_then(|s| s.container_statuses.as_ref())
        .into_iter()
        .flatten();
    containers.any(|c| {
        let running = c.state.as_ref().is_some_and(|s| s.running.is_some());
        c.name == CONTAINER && running && c.started == Some(true)
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::decide::tests::{at, settled, up};
    use crate::objects::desired;
    use crate::objects::tests::{cluster, elsewhere, settings};

    fn waiting() -> Value {
        json!({"containerStatuses": [{
            "name": "krishiv", "image": "i", "imageID": "", "ready": false, "restartCount": 9,
            "state": {"waiting": {"reason": "CrashLoopBackOff"}},
        }]})
    }

    fn unready() -> Value {
        let mut status = up();
        status["conditions"][0]["status"] = json!("False");
        status
    }

    /// A server that runs and has not passed its startup probe.
    fn starting() -> Value {
        let mut status = unready();
        status["containerStatuses"][0]["started"] = json!(false);
        status
    }

    /// A set at generation 2, seen by its controller at `observed`, and its pod in `status`.
    fn read(observed: Option<i64>, status: Value) -> (StatefulSet, Pod) {
        let seen = settled(&cluster(), status);
        let (mut set, mut pod) = (seen.stateful_set.unwrap(), seen.pod.unwrap());
        set.metadata.generation = Some(2);
        set.status = Some(
            serde_json::from_value(json!({"replicas": 1, "observedGeneration": observed})).unwrap(),
        );
        pod.metadata.resource_version = Some("7".to_owned());
        (set, pod)
    }

    fn resized() -> Desired {
        let mut cluster = cluster();
        cluster.spec.resources.memory = "16Gi".to_owned();
        desired(&cluster, &settings()).unwrap()
    }

    /// The same spec under an operator that makes another template of it.
    fn operator_upgraded() -> Desired {
        desired(&cluster(), &elsewhere()).unwrap()
    }

    fn delete_7() -> Replacement {
        Replacement::Delete(ReadPod {
            uid: "uid-pod".to_owned(),
            resource_version: "7".to_owned(),
        })
    }

    #[test]
    fn a_pod_of_the_wanted_template_stays() {
        let (set, pod) = read(Some(2), up());
        let same = desired(&cluster(), &settings()).unwrap();
        assert_eq!(
            replacement(&same, Some(&set), Some(&pod)),
            Replacement::None
        );
        assert_eq!(replacement(&resized(), Some(&set), None), Replacement::None);
    }

    #[test]
    fn a_ready_server_is_deleted_and_an_unready_one_is_left_until_it_is_ready() {
        let (set, pod) = read(Some(2), up());
        assert_eq!(replacement(&resized(), Some(&set), Some(&pod)), delete_7());
        let (set, pod) = read(Some(2), unready());
        let left = replacement(&resized(), Some(&set), Some(&pod));
        assert_eq!(left, Replacement::Unready);
    }

    #[test]
    fn a_server_that_has_not_started_is_replaced_at_once() {
        for status in [waiting(), starting(), json!({})] {
            let (set, pod) = read(Some(2), status);
            for wanted in [resized(), operator_upgraded()] {
                assert_eq!(replacement(&wanted, Some(&set), Some(&pod)), delete_7());
            }
        }
    }

    #[test]
    fn an_operator_upgrade_stops_no_started_server() {
        for status in [up(), unready()] {
            let (set, mut pod) = read(Some(2), status);
            let left = replacement(&operator_upgraded(), Some(&set), Some(&pod));
            assert_eq!(left, Replacement::OperatorOnly);
            // Nor does one that finds a pod without the hashes.
            pod.metadata.annotations = None;
            let left = replacement(&resized(), Some(&set), Some(&pod));
            assert_eq!(left, Replacement::OperatorOnly);
        }
    }

    #[test]
    fn nothing_is_replaced_before_the_controller_has_seen_the_template() {
        for status in [up(), waiting()] {
            for observed in [None, Some(1)] {
                let (set, pod) = read(observed, status.clone());
                let answer = replacement(&resized(), Some(&set), Some(&pod));
                assert_eq!(answer, Replacement::Wait);
            }
            let (_, pod) = read(Some(2), status);
            assert_eq!(replacement(&resized(), None, Some(&pod)), Replacement::Wait);
        }
    }

    #[test]
    fn a_pod_on_its_way_out_is_waited_for() {
        let (set, mut pod) = read(Some(2), up());
        pod.metadata.deletion_timestamp = Some(at(1));
        let answer = replacement(&resized(), Some(&set), Some(&pod));
        assert_eq!(answer, Replacement::Wait);
    }

    #[test]
    fn a_pod_without_an_annotation_is_outdated() {
        let (set, mut pod) = read(Some(2), waiting());
        pod.metadata.annotations = None;
        assert_eq!(replacement(&resized(), Some(&set), Some(&pod)), delete_7());
    }
}
