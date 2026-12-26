// SPDX-License-Identifier: Apache-2.0
//! [`Cluster`] over kube-rs, in the operator's one namespace. Each call is bounded by [`CALL_TIMEOUT`]; a call with no
//! answer in that time is [`ApiError::Lost`]. The client of [`client`] sends each request once.

use std::future::Future;
use std::time::Duration;

use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::coordination::v1::Lease;
use k8s_openapi::api::core::v1::{Event, EventSource, Pod, Service};
use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ObjectMeta, Time};
use kube::api::{
    ApiResource, DeleteParams, DynamicObject, ListParams, ObjectList, PostParams, Preconditions,
};
use kube::core::object::HasStatus;
use kube::{Api, Client, Config, CustomResourceExt, Resource, ResourceExt};

use crate::cluster::{ApiError, Cluster, Notice};
use crate::crd::{CRD_REVISION, KrishivCluster, KrishivClusterStatus, revision};
use crate::lease::Leases;
use crate::replace::ReadPod;

/// The bound of one API call.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// A client that never sends a request again by itself. kube's default retries 429, 503 and 504, a `POST` too, and
/// after a 503 or 504 the first one may have been carried out.
///
/// # Errors
/// The config does not build a client.
pub fn client(mut config: Config) -> Result<Client, kube::Error> {
    config.default_retry = false;
    Client::try_from(config)
}

/// Checks that the cluster's `KrishivCluster` definition is at least [`CRD_REVISION`]. An older one would silently
/// drop the fields it does not know. Reading a definition needs a ClusterRole; an install with only a Role gets 403
/// here, and the operator then starts with a warning and without the check.
///
/// # Errors
/// It is older, missing, or cannot be read; the text says what to do.
pub async fn check_definition(client: Client) -> Result<(), String> {
    let name = KrishivCluster::crd_name();
    let api: Api<CustomResourceDefinition> = Api::all(client);
    let answer = call(api.get(name)).await;
    if answer.as_ref().is_err_and(|e| e.code() == Some(403)) {
        tracing::warn!("no right to read the definition {name}: its revision is not checked");
        return Ok(());
    }
    let crd = found(answer)
        .map_err(|e| format!("cannot read the definition {name}: {e}"))?
        .ok_or_else(|| format!("{name} is not installed: install the krishiv-crds chart first"))?;
    match revision(&crd) {
        old if old < CRD_REVISION => Err(format!(
            "{name} is at revision {old} and this operator needs {CRD_REVISION}: upgrade the krishiv-crds chart first"
        )),
        _ => Ok(()),
    }
}

/// The most characters of an Event's message: the API server refuses one of more than 1,024 bytes.
const MESSAGE: usize = 250;

/// The Event that says `notice` about `object`.
fn event(object: &KrishivCluster, notice: &Notice, now: &Time) -> Event {
    Event {
        metadata: ObjectMeta {
            generate_name: Some(format!("{}.", object.name_any())),
            namespace: object.namespace(),
            ..ObjectMeta::default()
        },
        involved_object: object.object_ref(&()),
        type_: Some(if notice.warning { "Warning" } else { "Normal" }.to_owned()),
        reason: Some(notice.reason.to_owned()),
        message: Some(notice.message.chars().take(MESSAGE).collect()),
        source: Some(EventSource {
            component: Some("krishiv-cluster-operator".to_owned()),
            host: None,
        }),
        first_timestamp: Some(now.clone()),
        last_timestamp: Some(now.clone()),
        count: Some(1),
        ..Event::default()
    }
}

/// The APIs of one namespace.
#[derive(Clone)]
pub struct KubeCluster {
    /// The clusters, undecoded, so that one bad object is reported alone.
    pub objects: Api<DynamicObject>,
    /// The StatefulSets.
    pub stateful_sets: Api<StatefulSet>,
    /// The pods.
    pub pods: Api<Pod>,
    services: Api<Service>,
    events: Api<Event>,
    leases: Api<Lease>,
    lease: String,
    clusters: Api<KrishivCluster>,
}

impl std::fmt::Debug for KubeCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KubeCluster").finish_non_exhaustive()
    }
}

impl KubeCluster {
    /// The APIs of `namespace` through `client`, with the Lease called `lease`.
    #[must_use]
    pub fn new(client: Client, namespace: &str, lease: &str) -> Self {
        let kind = ApiResource::erase::<KrishivCluster>(&());
        Self {
            objects: Api::namespaced_with(client.clone(), namespace, &kind),
            stateful_sets: Api::namespaced(client.clone(), namespace),
            pods: Api::namespaced(client.clone(), namespace),
            services: Api::namespaced(client.clone(), namespace),
            events: Api::namespaced(client.clone(), namespace),
            leases: Api::namespaced(client.clone(), namespace),
            lease: lease.to_owned(),
            clusters: Api::namespaced(client, namespace),
        }
    }

    /// The clusters of the namespace that `selected` selects.
    ///
    /// # Errors
    /// The call failed or had no answer in [`CALL_TIMEOUT`].
    pub async fn list(&self, selected: &ListParams) -> Result<ObjectList<DynamicObject>, ApiError> {
        call(self.objects.list(selected)).await
    }
}

async fn call<T>(answer: impl Future<Output = Result<T, kube::Error>>) -> Result<T, ApiError> {
    match tokio::time::timeout(CALL_TIMEOUT, answer).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(kube::Error::Api(status))) => Err(ApiError::Status {
            code: status.code,
            message: status.message.clone(),
        }),
        Ok(Err(e)) => Err(ApiError::Lost(e.to_string())),
        Err(_) => Err(ApiError::Lost(format!("no answer in {CALL_TIMEOUT:?}"))),
    }
}

fn found<T>(answer: Result<T, ApiError>) -> Result<Option<T>, ApiError> {
    match answer {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.code() == Some(404) => Ok(None),
        Err(e) => Err(e),
    }
}

impl Cluster for KubeCluster {
    async fn object(&self, name: &str) -> Result<Option<DynamicObject>, ApiError> {
        found(call(self.objects.get(name)).await)
    }

    async fn service(&self, name: &str) -> Result<Option<Service>, ApiError> {
        found(call(self.services.get(name)).await)
    }

    async fn stateful_set(&self, name: &str) -> Result<Option<StatefulSet>, ApiError> {
        found(call(self.stateful_sets.get(name)).await)
    }

    async fn pod(&self, name: &str) -> Result<Option<Pod>, ApiError> {
        found(call(self.pods.get(name)).await)
    }

    async fn create_service(&self, service: &Service) -> Result<(), ApiError> {
        call(self.services.create(&PostParams::default(), service))
            .await
            .map(drop)
    }

    async fn replace_service(&self, service: &Service) -> Result<(), ApiError> {
        let name = service.name_any();
        call(
            self.services
                .replace(&name, &PostParams::default(), service),
        )
        .await
        .map(drop)
    }

    async fn create_stateful_set(&self, set: &StatefulSet) -> Result<(), ApiError> {
        call(self.stateful_sets.create(&PostParams::default(), set))
            .await
            .map(drop)
    }

    async fn replace_stateful_set(&self, set: &StatefulSet) -> Result<(), ApiError> {
        let name = set.name_any();
        call(
            self.stateful_sets
                .replace(&name, &PostParams::default(), set),
        )
        .await
        .map(drop)
    }

    async fn delete_pod(&self, name: &str, read: &ReadPod) -> Result<(), ApiError> {
        let params = DeleteParams {
            preconditions: Some(Preconditions {
                uid: Some(read.uid.clone()),
                resource_version: Some(read.resource_version.clone()),
            }),
            ..DeleteParams::default()
        };
        found(call(self.pods.delete(name, &params)).await).map(drop)
    }

    async fn write_status(
        &self,
        object: &KrishivCluster,
        status: &KrishivClusterStatus,
    ) -> Result<(), ApiError> {
        let mut new = object.clone();
        *new.status_mut() = Some(status.clone());
        let name = object.name_any();
        call(
            self.clusters
                .replace_status(&name, &PostParams::default(), &new),
        )
        .await
        .map(drop)
    }

    async fn notify(
        &self,
        object: &KrishivCluster,
        notice: &Notice,
        now: &Time,
    ) -> Result<(), ApiError> {
        let event = event(object, notice, now);
        call(self.events.create(&PostParams::default(), &event))
            .await
            .map(drop)
    }
}

impl Leases for KubeCluster {
    async fn lease(&self) -> Result<Option<Lease>, ApiError> {
        found(call(self.leases.get(&self.lease)).await)
    }

    async fn create_lease(&self, lease: &Lease) -> Result<(), ApiError> {
        let mut lease = lease.clone();
        lease.metadata.name = Some(self.lease.clone());
        call(self.leases.create(&PostParams::default(), &lease))
            .await
            .map(drop)
    }

    async fn replace_lease(&self, lease: &Lease) -> Result<(), ApiError> {
        call(
            self.leases
                .replace(&self.lease, &PostParams::default(), lease),
        )
        .await
        .map(drop)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::crd::{REVISION_ANNOTATION, definition};
    use crate::lease::LEASE_NAME;

    #[test]
    fn an_event_names_its_cluster_and_its_message_is_bounded() {
        let mut cluster = crate::objects::tests::cluster();
        cluster.metadata.uid = Some("u1".to_owned());
        let notice = Notice {
            warning: true,
            reason: "WriteRefused",
            message: "\u{1F980}".repeat(2000),
        };
        let event = event(&cluster, &notice, &crate::decide::tests::at(5));
        let about = &event.involved_object;
        assert_eq!(about.kind.as_deref(), Some("KrishivCluster"));
        assert_eq!(about.name, cluster.metadata.name);
        assert_eq!(about.uid.as_deref(), Some("u1"));
        assert_eq!(event.metadata.namespace, cluster.metadata.namespace);
        assert_eq!(event.type_.as_deref(), Some("Warning"));
        assert!(event.message.unwrap().len() <= 1024);
    }

    /// A server that answers every request with `status` and `body`, and counts the `POST`s.
    fn server(status: &'static str, body: String) -> (Config, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let posts = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&posts);
        std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let mut request = BufReader::new(&stream).lines().map_while(Result::ok);
                if request.next().is_some_and(|l| l.starts_with("POST ")) {
                    seen.fetch_add(1, Ordering::SeqCst);
                }
                // The rest of the head, so that closing does not reset the connection.
                request.take_while(|l| !l.is_empty()).for_each(drop);
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        (Config::new(url.parse().unwrap()), posts)
    }

    #[tokio::test]
    async fn a_create_answered_503_is_sent_once() {
        let (config, posts) = server("503 Service Unavailable", String::new());
        let cluster = KubeCluster::new(client(config).unwrap(), "default", LEASE_NAME);
        let answer = cluster.create_service(&Service::default()).await;
        assert_eq!(answer.unwrap_err().code(), Some(503));
        assert_eq!(posts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_404_is_none() {
        let (config, _) = server("404 Not Found", String::new());
        let cluster = KubeCluster::new(client(config).unwrap(), "default", LEASE_NAME);
        assert_eq!(cluster.pod("a-0").await, Ok(None));
    }

    #[tokio::test]
    async fn an_older_or_missing_definition_is_refused() {
        let check = |status, body| async move {
            check_definition(client(server(status, body).0).unwrap()).await
        };
        let mut crd = definition();
        let text = |crd: &CustomResourceDefinition| serde_json::to_string(crd).unwrap();
        assert_eq!(check("200 OK", text(&crd)).await, Ok(()));
        let old = (CRD_REVISION - 1).to_string();
        crd.metadata.annotations = Some([(REVISION_ANNOTATION.to_owned(), old)].into());
        let refused = check("200 OK", text(&crd)).await.unwrap_err();
        assert!(
            refused.contains("upgrade the krishiv-crds chart"),
            "{refused}"
        );
        let missing = check("404 Not Found", String::new()).await.unwrap_err();
        assert!(missing.contains("is not installed"), "{missing}");
    }

    #[tokio::test]
    async fn without_the_right_to_read_the_definition_the_operator_starts() {
        let (config, _) = server("403 Forbidden", String::new());
        assert_eq!(check_definition(client(config).unwrap()).await, Ok(()));
    }
}
