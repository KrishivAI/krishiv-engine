// SPDX-License-Identifier: Apache-2.0
//! Whether the running pod has to give way to a new one, and whether it may: the first half of a resize or an upgrade.
//! The StatefulSet's update strategy is `OnDelete`, so a new pod comes only after the old one is deleted, and the
//! volume stays.

use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::Pod;

use crate::objects::{CONTAINER, TEMPLATE_ANNOTATION};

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
    /// To be deleted now: no server runs in it, so there is nothing to drain. This is also the way back from a version
    /// that does not start.
    Delete(ReadPod),
    /// To be drained first, and then deleted.
    Drain(ReadPod),
}

/// Compares `pod` with the template whose hash is `wanted`. `set` is the StatefulSet as read, already written with that
/// template.
#[must_use]
pub fn replacement(wanted: &str, set: &StatefulSet, pod: Option<&Pod>) -> Replacement {
    let Some(pod) = pod else {
        return Replacement::None;
    };
    let annotations = pod.metadata.annotations.as_ref();
    let made_from = annotations.and_then(|a| a.get(TEMPLATE_ANNOTATION));
    if made_from.is_some_and(|hash| hash == wanted) {
        return Replacement::None;
    }
    if pod.metadata.deletion_timestamp.is_some() || !seen_by_controller(set) {
        return Replacement::Wait;
    }
    let (Some(uid), Some(resource_version)) = (
        pod.metadata.uid.clone(),
        pod.metadata.resource_version.clone(),
    ) else {
        return Replacement::Wait;
    };
    let read = ReadPod {
        uid,
        resource_version,
    };
    if server_runs(pod) {
        Replacement::Drain(read)
    } else {
        Replacement::Delete(read)
    }
}

fn seen_by_controller(set: &StatefulSet) -> bool {
    let observed = set.status.as_ref().and_then(|s| s.observed_generation);
    observed
        .zip(set.metadata.generation)
        .is_some_and(|(observed, latest)| observed >= latest)
}

/// Whether the server's process runs, ready or not. One that is not ready may still hold queries.
pub(crate) fn server_runs(pod: &Pod) -> bool {
    let status = pod.status.as_ref();
    let mut containers = status
        .and_then(|s| s.container_statuses.as_ref())
        .into_iter()
        .flatten();
    containers.any(|c| c.name == CONTAINER && c.state.as_ref().is_some_and(|s| s.running.is_some()))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::decide::tests::{at, settled, up};
    use crate::objects::tests::cluster;

    fn waiting() -> Value {
        json!({"containerStatuses": [{
            "name": "krishiv", "image": "i", "imageID": "", "ready": false, "restartCount": 9,
            "state": {"waiting": {"reason": "CrashLoopBackOff"}},
        }]})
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

    fn pod_7() -> ReadPod {
        ReadPod {
            uid: "uid-pod".to_owned(),
            resource_version: "7".to_owned(),
        }
    }

    #[test]
    fn a_pod_of_the_wanted_template_stays() {
        let (set, pod) = read(Some(2), up());
        let hash = pod.metadata.annotations.as_ref().unwrap()[TEMPLATE_ANNOTATION].clone();
        assert_eq!(replacement(&hash, &set, Some(&pod)), Replacement::None);
        assert_eq!(replacement("new", &set, None), Replacement::None);
    }

    #[test]
    fn a_running_server_is_drained_first_ready_or_not() {
        let (set, pod) = read(Some(2), up());
        let drain = Replacement::Drain(pod_7());
        assert_eq!(replacement("new", &set, Some(&pod)), drain);
        let mut unready = up();
        unready["conditions"][0]["status"] = json!("False");
        let (set, pod) = read(Some(2), unready);
        assert_eq!(replacement("new", &set, Some(&pod)), drain);
    }

    #[test]
    fn a_server_that_does_not_run_is_replaced_at_once() {
        for status in [waiting(), json!({})] {
            let (set, pod) = read(Some(2), status);
            let delete = Replacement::Delete(pod_7());
            assert_eq!(replacement("new", &set, Some(&pod)), delete);
        }
    }

    #[test]
    fn nothing_is_replaced_before_the_controller_has_seen_the_template() {
        for observed in [None, Some(1)] {
            for status in [up(), waiting()] {
                let (set, pod) = read(observed, status);
                assert_eq!(replacement("new", &set, Some(&pod)), Replacement::Wait);
            }
        }
    }

    #[test]
    fn a_pod_on_its_way_out_is_waited_for() {
        let (set, mut pod) = read(Some(2), up());
        pod.metadata.deletion_timestamp = Some(at(1));
        assert_eq!(replacement("new", &set, Some(&pod)), Replacement::Wait);
    }

    #[test]
    fn a_pod_without_an_annotation_is_outdated() {
        let (set, mut pod) = read(Some(2), waiting());
        pod.metadata.annotations = None;
        let delete = Replacement::Delete(pod_7());
        assert_eq!(replacement("new", &set, Some(&pod)), delete);
    }
}
