// SPDX-License-Identifier: Apache-2.0
//! One pass over one cluster: read its objects, [`decide`], write, and show the status.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::ResourceExt;
use kube::api::DynamicObject;

use crate::cluster::{ApiError, Cluster, Notice};
use crate::crd::KrishivCluster;
use crate::decide::{Next, Seen, Step, decide, refused};
use crate::objects::{desired, nodes_name, pod_name};
use crate::settings::Settings;

/// A pass that could not finish. The next one starts from what is then there.
#[derive(Debug, thiserror::Error)]
pub enum PassError {
    /// A call failed.
    #[error(transparent)]
    Api(#[from] ApiError),
    /// The object is not a `KrishivCluster`.
    #[error("not a KrishivCluster: {0}")]
    Decode(String),
}

/// Passes `object`, if it is one of the clusters `settings` select.
///
/// # Errors
/// The object does not decode, or a call failed for a reason that may pass.
pub async fn run(
    api: &impl Cluster,
    object: DynamicObject,
    settings: &Settings,
    now: &Time,
) -> Result<Next, PassError> {
    // Another operator's. The watch of the pods still names it.
    if !settings.selects(object.labels()) {
        return Ok(Next::Later);
    }
    // Its objects have it as their owner, so Kubernetes deletes them.
    if object.metadata.deletion_timestamp.is_some() {
        return Ok(Next::Later);
    }
    let cluster: KrishivCluster = object
        .try_parse()
        .map_err(|e| PassError::Decode(e.to_string()))?;
    let name = cluster.name_any();
    let nodes = nodes_name(&name);
    let pod = pod_name(&name);
    let (nodes, client, stateful_set, pod) = futures::try_join!(
        api.service(&nodes),
        api.service(&name),
        api.stateful_set(&name),
        api.pod(&pod),
    )?;
    let seen = Seen {
        nodes,
        client,
        stateful_set,
        pod,
    };
    let mut decision = decide(&cluster, &desired(&cluster, settings), &seen, now);
    // The first refused write is the one the status shows; the writes that do not depend on it are still made.
    let mut shown = false;
    for step in &decision.steps {
        let answer = match step {
            Step::CreateService(s) => api.create_service(s).await,
            Step::ReplaceService(s) => api.replace_service(s).await,
            Step::CreateStatefulSet(s) => api.create_stateful_set(s).await,
            Step::ReplaceStatefulSet(s) => api.replace_stateful_set(s).await,
            Step::DeletePod { name, read } => api.delete_pod(name, read).await,
        };
        match answer {
            Ok(()) => {
                tracing::info!(cluster = name, "{}", describe(step));
                let notice = Notice {
                    warning: false,
                    reason: reason(step),
                    message: describe(step),
                };
                notify(api, &cluster, &notice, now).await;
            }
            // Somebody else wrote first: read again.
            Err(e) if e.code() == Some(409) => decision.again = Next::Soon,
            // The user sees why. The same write would be refused again, so it waits for the resync; a 500 (an
            // admission webhook that does not answer, for example) may pass, so its first one is tried again soon.
            Err(ApiError::Status { code, message }) if matches!(code, 400 | 403 | 422 | 500) => {
                tracing::warn!(
                    cluster = name,
                    code,
                    "{} refused: {message}",
                    describe(step)
                );
                // Later refusals of this pass are only logged, so one notice stands for them.
                if !shown {
                    refused(&mut decision.status, &cluster, now, message.clone());
                    shown = true;
                    if cluster.status.as_ref() != Some(&decision.status) {
                        if code == 500 {
                            decision.again = Next::Soon;
                        }
                        let notice = Notice {
                            warning: true,
                            reason: "WriteRefused",
                            message: format!("cannot {}: {message}", describe(step)),
                        };
                        notify(api, &cluster, &notice, now).await;
                    }
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
    if cluster.status.as_ref() != Some(&decision.status) {
        match api.write_status(&cluster, &decision.status).await {
            Ok(()) => {}
            // The cluster was changed or deleted since it was read.
            Err(e) if matches!(e.code(), Some(404 | 409)) => decision.again = Next::Soon,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(decision.again)
}

/// Writes an Event. The status says all that matters, so a pass goes on without one.
async fn notify(api: &impl Cluster, cluster: &KrishivCluster, notice: &Notice, now: &Time) {
    if let Err(e) = api.notify(cluster, notice, now).await {
        tracing::warn!(cluster = cluster.name_any(), "no event written: {e}");
    }
}

/// The reason of the Event for a step that was carried out.
fn reason(step: &Step) -> &'static str {
    match step {
        Step::CreateService(_) | Step::CreateStatefulSet(_) => "Created",
        Step::ReplaceService(_) | Step::ReplaceStatefulSet(_) => "Updated",
        Step::DeletePod { .. } => "PodReplaced",
    }
}

fn describe(step: &Step) -> String {
    match step {
        Step::CreateService(s) => format!("create the Service {}", s.name_any()),
        Step::ReplaceService(s) => format!("replace the Service {}", s.name_any()),
        Step::CreateStatefulSet(s) => format!("create the StatefulSet {}", s.name_any()),
        Step::ReplaceStatefulSet(s) => format!("replace the StatefulSet {}", s.name_any()),
        Step::DeletePod { name, .. } => format!("delete the pod {name}"),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use k8s_openapi::api::apps::v1::StatefulSet;
    use k8s_openapi::api::core::v1::{Pod, Service};

    use super::*;
    use crate::crd::KrishivClusterStatus;
    use crate::decide::DEGRADED;
    use crate::decide::tests::{at, settled, up};
    use crate::objects::tests::{cluster, settings};
    use crate::replace::ReadPod;
    use crate::settings::ClusterLabel;

    /// Holds `seen`, records the calls that write, and answers the writes to a StatefulSet and a pod with `set_answer`.
    #[derive(Default)]
    struct Fake {
        seen: Seen,
        set_answer: Option<ApiError>,
        writes: RefCell<Vec<String>>,
        notices: RefCell<Vec<Notice>>,
        status: RefCell<Option<KrishivClusterStatus>>,
    }

    impl Fake {
        fn wrote(&self, what: &str, name: &str) {
            self.writes.borrow_mut().push(format!("{what} {name}"));
        }

        fn set(&self) -> Result<(), ApiError> {
            self.set_answer.clone().map_or(Ok(()), Err)
        }
    }

    impl Cluster for Fake {
        async fn object(&self, _: &str) -> Result<Option<DynamicObject>, ApiError> {
            Ok(None)
        }
        async fn service(&self, name: &str) -> Result<Option<Service>, ApiError> {
            let nodes = name.ends_with("-nodes");
            let service = if nodes {
                &self.seen.nodes
            } else {
                &self.seen.client
            };
            Ok(service.clone())
        }
        async fn stateful_set(&self, _: &str) -> Result<Option<StatefulSet>, ApiError> {
            Ok(self.seen.stateful_set.clone())
        }
        async fn pod(&self, _: &str) -> Result<Option<Pod>, ApiError> {
            Ok(self.seen.pod.clone())
        }
        async fn create_service(&self, s: &Service) -> Result<(), ApiError> {
            self.wrote("create", &s.name_any());
            Ok(())
        }
        async fn replace_service(&self, s: &Service) -> Result<(), ApiError> {
            self.wrote("replace", &s.name_any());
            Ok(())
        }
        async fn create_stateful_set(&self, s: &StatefulSet) -> Result<(), ApiError> {
            self.wrote("create set", &s.name_any());
            self.set()
        }
        async fn replace_stateful_set(&self, s: &StatefulSet) -> Result<(), ApiError> {
            self.wrote("replace set", &s.name_any());
            self.set()
        }
        async fn delete_pod(&self, name: &str, pod: &ReadPod) -> Result<(), ApiError> {
            self.wrote("delete pod", &format!("{name} {}", pod.resource_version));
            self.set()
        }
        async fn write_status(
            &self,
            _: &KrishivCluster,
            status: &KrishivClusterStatus,
        ) -> Result<(), ApiError> {
            *self.status.borrow_mut() = Some(status.clone());
            Ok(())
        }
        // Refused: a pass must not depend on it.
        async fn notify(
            &self,
            _: &KrishivCluster,
            notice: &Notice,
            _: &Time,
        ) -> Result<(), ApiError> {
            self.notices.borrow_mut().push(notice.clone());
            self::status(403).map_or(Ok(()), Err)
        }
    }

    fn raw(cluster: &KrishivCluster) -> DynamicObject {
        serde_json::from_value(serde_json::to_value(cluster).unwrap()).unwrap()
    }

    async fn pass(fake: &Fake, cluster: &KrishivCluster) -> Result<Next, PassError> {
        run(fake, raw(cluster), &settings(), &at(100)).await
    }

    fn status(code: u16) -> Option<ApiError> {
        let message = "no".to_owned();
        Some(ApiError::Status { code, message })
    }

    #[tokio::test]
    async fn a_new_cluster_is_created_and_a_settled_one_is_left_alone() {
        let mut cluster = cluster();
        let fake = Fake::default();
        assert_eq!(pass(&fake, &cluster).await.unwrap(), Next::Later);
        let writes = ["create a-nodes", "create a", "create set a"];
        assert_eq!(*fake.writes.borrow(), writes);
        assert!(fake.status.borrow().is_some());
        let notices = fake.notices.take();
        assert_eq!(notices.len(), 3);
        assert!(notices.iter().all(|n| n.reason == "Created" && !n.warning));

        let fake = Fake {
            seen: settled(&cluster, up()),
            ..Fake::default()
        };
        pass(&fake, &cluster).await.unwrap();
        cluster.status = fake.status.take();
        assert!(cluster.status.is_some());
        pass(&fake, &cluster).await.unwrap();
        assert!(fake.writes.borrow().is_empty());
        assert_eq!(*fake.status.borrow(), None);
    }

    #[tokio::test]
    async fn a_deleted_cluster_is_not_touched() {
        let mut cluster = cluster();
        cluster.metadata.deletion_timestamp = Some(at(1));
        let fake = Fake::default();
        assert_eq!(pass(&fake, &cluster).await.unwrap(), Next::Later);
        assert!(fake.writes.borrow().is_empty() && fake.status.borrow().is_none());
    }

    #[tokio::test]
    async fn a_refused_write_is_shown_and_a_lost_race_is_run_again() {
        let answered = |set_answer| Fake {
            set_answer,
            ..Fake::default()
        };
        let fake = answered(status(422));
        assert_eq!(pass(&fake, &cluster()).await.unwrap(), Next::Later);
        let shown = fake.status.take().unwrap().conditions;
        let shown: Vec<_> = shown.iter().filter(|c| c.type_ == DEGRADED).collect();
        assert_eq!(shown.len(), 1);
        assert_eq!(
            (&*shown[0].reason, &*shown[0].message),
            ("WriteRefused", "no")
        );

        let fake = answered(status(409));
        assert_eq!(pass(&fake, &cluster()).await.unwrap(), Next::Soon);
        let fake = answered(status(500));
        assert_eq!(pass(&fake, &cluster()).await.unwrap(), Next::Soon);
        let shown = fake.status.take().unwrap();
        assert!(shown.conditions.iter().any(|c| c.reason == "WriteRefused"));
        let warned = |fake: &Fake| fake.notices.borrow().iter().filter(|n| n.warning).count();
        assert_eq!(warned(&fake), 1);
        // The same answer again is neither told again nor tried again before the resync.
        let mut told = cluster();
        told.status = Some(shown);
        let fake = answered(status(500));
        assert_eq!(pass(&fake, &told).await.unwrap(), Next::Later);
        assert_eq!(warned(&fake), 0);
        let fake = answered(status(503));
        assert!(matches!(
            pass(&fake, &cluster()).await,
            Err(PassError::Api(_))
        ));
        assert_eq!(*fake.status.borrow(), None);
    }

    #[tokio::test]
    async fn an_outdated_pod_is_deleted_as_it_was_read() {
        let old = cluster();
        let mut cluster = old.clone();
        cluster.spec.version = "0.4.1".to_owned();
        for pod_status in [serde_json::json!({}), up()] {
            let mut seen = settled(&cluster, serde_json::json!({}));
            seen.pod = settled(&old, pod_status).pod;
            let pod = seen.pod.as_mut().unwrap();
            pod.metadata.resource_version = Some("7".to_owned());
            let set = seen.stateful_set.as_mut().unwrap();
            set.metadata.generation = Some(1);
            let status = serde_json::json!({"replicas": 1, "observedGeneration": 1});
            set.status = Some(serde_json::from_value(status).unwrap());
            for (set_answer, next) in [(None, Next::Later), (self::status(409), Next::Soon)] {
                let fake = Fake {
                    seen: seen.clone(),
                    set_answer,
                    ..Fake::default()
                };
                assert_eq!(pass(&fake, &cluster).await.unwrap(), next);
                assert_eq!(*fake.writes.borrow(), ["delete pod a-0 7"]);
            }
        }
    }

    #[tokio::test]
    async fn an_object_of_another_shape_is_a_decode_error() {
        let mut object = raw(&cluster());
        object.data["spec"]["storage"] = 1.into();
        let answer = run(&Fake::default(), object, &settings(), &at(1)).await;
        assert!(matches!(answer, Err(PassError::Decode(_))));
    }

    #[tokio::test]
    async fn a_cluster_of_another_operator_is_left_alone() {
        let mut own = settings();
        own.cluster_label = Some(ClusterLabel::parse("example.com/install=a").unwrap());
        let mut object = raw(&cluster());
        // It would not decode, so nothing of it is read.
        object.data["spec"]["storage"] = 1.into();
        let fake = Fake::default();
        for install in [None, Some("b")] {
            object.metadata.labels =
                install.map(|v| [("example.com/install".to_owned(), v.to_owned())].into());
            let answer = run(&fake, object.clone(), &own, &at(1)).await;
            assert!(matches!(answer, Ok(Next::Later)));
        }
        assert!(fake.writes.borrow().is_empty() && fake.status.borrow().is_none());

        let mut mine = cluster();
        mine.metadata.labels = Some([("example.com/install".to_owned(), "a".to_owned())].into());
        run(&fake, raw(&mine), &own, &at(1)).await.unwrap();
        assert!(!fake.writes.borrow().is_empty());
    }
}
