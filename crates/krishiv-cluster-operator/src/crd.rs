// SPDX-License-Identifier: Apache-2.0
//! The `KrishivCluster` kind (`cluster.krishiv.ai/v1alpha1`) and the text of its definition in
//! `charts/krishiv-crds`, which a test holds equal to these types.
#![expect(
    unreachable_pub,
    reason = "kube's KubeSchema derive generates a public type inside a function"
)]

use std::collections::BTreeMap;

use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kube::{CustomResource, CustomResourceExt, KubeSchema};
use serde::{Deserialize, Serialize};

/// The revision of the definition. Raise it with every change of the types here: the chart never replaces a newer
/// definition with an older one, and the operator does not start on an older one than its own.
pub const CRD_REVISION: u32 = 3;

/// The annotation that carries [`CRD_REVISION`].
pub const REVISION_ANNOTATION: &str = "krishiv.ai/crd-revision";

// A new field of the spec is left out of the JSON while it has its default. Otherwise the spec hash of every pod changes,
// and an operator upgrade stops every running server.
/// One Krishiv cluster. In this version it is one server pod, coordinator and worker in one process.
#[derive(CustomResource, KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[kube(
    group = "cluster.krishiv.ai",
    version = "v1alpha1",
    kind = "KrishivCluster",
    plural = "krishivclusters",
    namespaced,
    doc = "A Krishiv cluster, run by krishiv-cluster-operator.",
    status = "KrishivClusterStatus",
    derive = "PartialEq",
    validation = Rule::new("size(self.metadata.name) <= 48 && self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')")
        .message("the name must start with a letter, hold only a-z, 0-9 and '-', and have at most 48 characters"),
    // Both are names of another cluster's objects: `<cluster>-nodes` is its headless Service, and `<cluster>-n<number>`
    // are to be the StatefulSets of its further coordinators.
    validation = Rule::new("!self.metadata.name.matches('-n(odes|[0-9]+)$')")
        .message("the name must not end in '-nodes' or in '-n' and a number: other clusters use such names for their objects"),
    validation = Rule::new("has(self.spec.storage) == has(oldSelf.spec.storage)").message("storage cannot be changed"),
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].status"}"#,
    printcolumn = r#"{"name":"Reason","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].reason"}"#,
    printcolumn = r#"{"name":"Version","type":"string","jsonPath":".status.coordinators[0].version"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct KrishivClusterSpec {
    /// The Krishiv version to run. It is also the image tag, unless `image` is set.
    #[schemars(
        length(max = 63),
        regex(pattern = r"^[0-9A-Za-z]([0-9A-Za-z_.-]*[0-9A-Za-z])?$")
    )]
    pub version: String,
    /// The full image reference to run instead of the operator's image repository with `version` as its tag. The image
    /// must hold that version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 512))]
    pub image: Option<String>,
    /// How many coordinators run. This version accepts only 1.
    #[serde(default = "default_coordinators")]
    #[schemars(range(min = 1, max = 1))]
    pub coordinators: i32,
    /// Whether a coordinator also does the work of a worker. This version accepts only `true`.
    #[serde(default = "default_embedded_worker")]
    #[x_kube(validation = Rule::new("self").message("this version has no other workers, so it must be true"))]
    pub embedded_worker: bool,
    /// The CPU, memory and node disk of each coordinator pod.
    pub resources: Resources,
    /// The volume of each coordinator, mounted at `/data`. It cannot be changed, added or removed, and it is kept when the
    /// cluster is deleted. Without it `/data` is on the node's disk and its content is lost with the pod: on every
    /// upgrade, suspend and move to another node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[x_kube(validation = Rule::new("self == oldSelf").message("storage cannot be changed"))]
    pub storage: Option<Storage>,
    /// The Secret with the administrator's token.
    pub auth_secret: SecretKey,
    /// Stop the server and keep its volume.
    #[serde(default)]
    pub suspend: bool,
    /// Why `suspend` is set, as one word such as `IdleStop`. It is shown in the `Ready` condition and changes nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 63), regex(pattern = r"^[A-Z][A-Za-z0-9]*$"))]
    pub suspend_reason: Option<String>,
    /// How long running queries may finish when the server stops, before they are cancelled.
    #[serde(default = "default_drain")]
    #[schemars(range(min = 1, max = 86400))]
    pub drain_grace_seconds: i64,
    /// Server settings, `krishiv.*` and `spark.*`. Authentication, TLS and `krishiv.server.shutdownTimeout` are the
    /// operator's and are refused here, except the authentication settings that the operator was started to allow. Do
    /// not put secrets in it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(extend("maxProperties" = 256))]
    pub settings: BTreeMap<String, String>,
    /// Secrets whose keys become environment variables of the server, for example object store credentials.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 16), inner(length(min = 1, max = 253)))]
    pub environment_secrets: Vec<String>,
}

/// CPU, memory and disk of the node, each both requested and the limit.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Resources {
    /// CPU, as a Kubernetes quantity.
    #[schemars(length(max = 32))]
    #[x_kube(validation = Rule::new("isQuantity(self) && quantity(self).isGreaterThan(quantity('0'))").message("must be a quantity above 0"))]
    pub cpu: String,
    /// Memory, as a Kubernetes quantity.
    #[schemars(length(max = 32))]
    #[x_kube(validation = Rule::new("isQuantity(self) && quantity(self).isGreaterThan(quantity('0'))").message("must be a quantity above 0"))]
    pub memory: String,
    /// Disk of the node, as a Kubernetes quantity: spill files, temporary files, logs, and `/data` when there is no
    /// `storage`. Kubernetes stops a pod that uses more. Without it there is no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 32))]
    #[x_kube(validation = Rule::new("isQuantity(self) && quantity(self).isGreaterThan(quantity('0'))").message("must be a quantity above 0"))]
    pub ephemeral_storage: Option<String>,
}

/// The data volume.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Storage {
    /// Size, as a Kubernetes quantity.
    #[schemars(length(max = 32))]
    #[x_kube(validation = Rule::new("isQuantity(self) && quantity(self).isGreaterThan(quantity('0'))").message("must be a quantity above 0"))]
    pub size: String,
    /// The storage class; the Kubernetes cluster's default when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 253))]
    pub class_name: Option<String>,
}

/// One key of a Secret in the cluster's namespace. The operator names it to the pod and never reads it.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SecretKey {
    /// The Secret's name.
    #[schemars(length(min = 1, max = 253))]
    pub name: String,
    /// The key; its value is a token of at least 32 characters.
    #[serde(default = "default_key")]
    #[schemars(length(min = 1, max = 253))]
    pub key: String,
}

fn default_key() -> String {
    "token".to_owned()
}

const fn default_coordinators() -> i32 {
    1
}

const fn default_embedded_worker() -> bool {
    true
}

const fn default_drain() -> i64 {
    300
}

/// What the operator last saw. It is only shown: the operator never decides on it.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct KrishivClusterStatus {
    /// The `metadata.generation` this status describes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// The identity of the cluster. In this version it is the resource's UID; a later version takes it from the data
    /// volume and it then changes once, so do not store it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    /// The Spark Connect address for clients inside the Kubernetes cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// The coordinators whose pods exist.
    #[serde(default)]
    pub coordinators: Vec<CoordinatorStatus>,
    /// The last end of a server that the operator saw. It stays when the server starts again, in the same pod or in a
    /// new one, and while the cluster is suspended. An end is not seen if its pod is gone before the operator reads it,
    /// for example with its node: compare `process`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_end: Option<ServerEnd>,
    /// `Ready`, `Upgrading` and `Degraded`. The reason `InvalidSpec` with an `observedGeneration` equal to
    /// `metadata.generation` is final: it changes only when the spec does.
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

/// One coordinator.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CoordinatorStatus {
    /// The pod's name.
    pub name: String,
    /// The version the pod was made for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Which run of the server this is: the pod's UID, `/`, and how often its container was restarted. It differs after
    /// every start, and is absent while no server runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process: Option<String>,
    /// Whether this coordinator answers.
    pub ready: bool,
    /// When this run of the server first answered. It stays while the server drains.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_at: Option<Time>,
    /// Its own host and port for Spark Connect and Flight SQL, with TLS.
    pub connect_address: String,
    /// Its own host and port for probes, metrics and the admin API, with TLS.
    pub admin_address: String,
}

/// How one run of a server ended.
#[derive(KubeSchema, Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ServerEnd {
    /// The run that ended, as `process` of its coordinator named it.
    pub process: String,
    /// When its container started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Time>,
    /// When it first answered. Absent if the operator did not see it answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_at: Option<Time>,
    /// When it ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Time>,
    /// The exit code: 0 after a drain that finished.
    pub exit_code: i32,
    /// The reason Kubernetes gives, such as `Completed`, `Error` or `OOMKilled`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// The definition with its revision, kept when the chart is uninstalled.
#[must_use]
pub fn definition() -> CustomResourceDefinition {
    let mut crd = KrishivCluster::crd();
    crd.metadata.annotations = Some(BTreeMap::from([
        ("helm.sh/resource-policy".to_owned(), "keep".to_owned()),
        (REVISION_ANNOTATION.to_owned(), CRD_REVISION.to_string()),
    ]));
    crd
}

/// The revision a definition in a cluster carries; 0 without a readable one.
#[must_use]
pub fn revision(crd: &CustomResourceDefinition) -> u32 {
    let annotations = crd.metadata.annotations.as_ref();
    annotations
        .and_then(|a| a.get(REVISION_ANNOTATION)?.parse().ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `KRISHIV_BLESS=1` writes the file.
    #[test]
    fn the_chart_holds_this_definition() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../charts/krishiv-crds/files/krishivclusters.yaml"
        );
        // JSON is YAML; helm's `fromYaml` reads it.
        let text = serde_json::to_string_pretty(&definition()).unwrap() + "\n";
        if std::env::var_os("KRISHIV_BLESS").is_some() {
            std::fs::write(path, &text).unwrap();
        }
        let file = std::fs::read_to_string(path).unwrap();
        assert!(
            file == text,
            "{path} is stale: raise CRD_REVISION if the schema changed, then run this test with KRISHIV_BLESS=1"
        );
    }

    #[test]
    fn the_revision_is_read_back() {
        let mut crd = definition();
        assert_eq!(revision(&crd), CRD_REVISION);
        crd.metadata.annotations = None;
        assert_eq!(revision(&crd), 0);
    }

    #[test]
    fn a_short_spec_gets_the_defaults() {
        let spec: KrishivClusterSpec = serde_json::from_value(serde_json::json!({
            "version": "0.4.0",
            "resources": {"cpu": "2", "memory": "8Gi"},
            "storage": {"size": "10Gi"},
            "authSecret": {"name": "token"},
        }))
        .unwrap();
        assert_eq!(spec.auth_secret.key, "token");
        assert_eq!(spec.drain_grace_seconds, 300);
        assert_eq!((spec.coordinators, spec.embedded_worker), (1, true));
        assert!(!spec.suspend);
    }
}
