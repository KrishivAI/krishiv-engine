// SPDX-License-Identifier: Apache-2.0
//! The objects one `KrishivCluster` asks for: a headless Service (the StatefulSet's `serviceName`, which cannot be
//! changed later), a Service for clients, and a StatefulSet of one pod, with a volume if the cluster has storage.

use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::{
    StatefulSet, StatefulSetPersistentVolumeClaimRetentionPolicy, StatefulSetSpec,
    StatefulSetUpdateStrategy,
};
use k8s_openapi::api::core::v1::{
    Capabilities, Container, ContainerPort, EmptyDirVolumeSource, EnvFromSource, EnvVar,
    HTTPGetAction, KeyToPath, PersistentVolumeClaim, PersistentVolumeClaimSpec, PodSecurityContext,
    PodSpec, PodTemplateSpec, Probe, ResourceRequirements, SeccompProfile, SecretEnvSource,
    SecretVolumeSource, SecurityContext, Service, ServicePort, ServiceSpec, Volume, VolumeMount,
    VolumeResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::Resource;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::crd::{KrishivCluster, KrishivClusterSpec, Storage};
use crate::settings::Settings;

/// The value of the `app.kubernetes.io/managed-by` label.
pub const MANAGER: &str = "krishiv-cluster-operator";
/// The label with the name of the program.
pub const NAME_LABEL: &str = "app.kubernetes.io/name";
/// The label with the cluster's name.
pub const INSTANCE_LABEL: &str = "app.kubernetes.io/instance";
/// The label [`MANAGER`] is the value of.
pub const MANAGED_LABEL: &str = "app.kubernetes.io/managed-by";
/// The label with a pod's role. It is in the StatefulSet's selector, which cannot change later, so that the selector
/// never matches the pods of another role.
pub const COMPONENT_LABEL: &str = "app.kubernetes.io/component";
/// What the names of the operator's own labels and annotations start with.
pub(crate) const OWN_PREFIX: &str = "cluster.krishiv.ai/";
/// The label with a coordinator's number, on its StatefulSet, pod and volume claim. Several coordinators are to be
/// several StatefulSets, one each. This one is in the set's selector, which cannot change later, so that the set never
/// matches the pod of another coordinator. The Services do not select by it.
pub const COORDINATOR_LABEL: &str = "cluster.krishiv.ai/coordinator";
/// On a Service and a StatefulSet: the hash of what the operator last wrote.
pub const HASH_ANNOTATION: &str = "cluster.krishiv.ai/hash";
/// On a pod: the hash of the template it was made from.
pub const TEMPLATE_ANNOTATION: &str = "cluster.krishiv.ai/template-hash";
/// On a pod: the hash of the parts of the spec it was made from that need a new pod when they change. An operator upgrade
/// can change the template and not this, and then a running server is left alone.
pub const SPEC_ANNOTATION: &str = "cluster.krishiv.ai/spec-hash";
/// On a pod: the Krishiv version it runs.
pub const VERSION_ANNOTATION: &str = "cluster.krishiv.ai/version";

/// The Spark Connect and Flight SQL port.
pub const CONNECT_PORT: i32 = 15002;
/// The admin port: probes, metrics, admin API and console.
pub const ADMIN_PORT: i32 = 8080;

/// The name of the container that runs the server.
pub const CONTAINER: &str = "krishiv";
/// The image's user and group.
const IMAGE_ID: i64 = 10001;
/// The folder of the volume that is mounted at `/data`, where users' queries may read and write. The rest of the volume
/// stays out of their reach, for files of the server itself. Data written under one folder is not found under another,
/// so this cannot change later.
const DATA_FOLDER: &str = "data";
const HOME: &str = "/var/lib/krishiv";
const TLS_DIR: &str = "/var/lib/krishiv/tls";
const TOKEN_DIR: &str = "/run/krishiv/auth";
pub(crate) const SHUTDOWN_TIMEOUT: &str = "krishiv.server.shutdownTimeout";
/// What the names of the authentication settings start with.
pub(crate) const AUTH: &str = "krishiv.auth.";
/// The image sets these itself. It stops doing so when one is on the command line, unless [`KEEP_SECURITY`] is set.
const RESERVED: [&str; 3] = [AUTH, "krishiv.server.tls.", "spark.connect.authenticate."];
/// The variable that makes the image add its own token and certificate although an argument sets authentication.
const KEEP_SECURITY: &str = "KRISHIV_KEEP_SECURITY";
/// The time a pod has past its drain grace. The server needs 15 seconds of it.
const STOP_MARGIN: i64 = 30;

/// A spec that cannot be run although the API server accepted it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpecError {
    /// A setting that is the operator's.
    #[error(
        "the setting `{0}`, or this value of it, is the operator's and cannot be in spec.settings"
    )]
    Reserved(String),
    /// A key that is no setting.
    #[error(
        "`{0}` in spec.settings is not a setting name: it must start with `krishiv.` or `spark.` and hold no `=`"
    )]
    NotASetting(String),
    /// An object that was not read from the API server.
    #[error("the object has no name or uid")]
    NoIdentity,
}

/// What should exist for one cluster.
#[derive(Debug, Clone, PartialEq)]
pub struct Desired {
    /// The headless Service.
    pub nodes: Service,
    /// The Service for clients.
    pub client: Service,
    /// The StatefulSet.
    pub stateful_set: StatefulSet,
    /// The value of [`TEMPLATE_ANNOTATION`] on a pod made from it.
    pub template_hash: String,
    /// The value of [`SPEC_ANNOTATION`] on a pod made from it.
    pub spec_hash: String,
}

/// The headless Service's name.
#[must_use]
pub fn nodes_name(cluster: &str) -> String {
    format!("{cluster}-nodes")
}

/// The pod's name. The StatefulSet of this pod has the cluster's name and is coordinator 0. The sets of further
/// coordinators are to be named `<cluster>-n<number>`; the definition refuses such a name for a cluster. With a
/// cluster's name of 48 characters that leaves room for numbers up to 99: Kubernetes adds a hyphen and 10 characters to
/// the set's name for the pod's revision label, which has at most 63.
#[must_use]
pub fn pod_name(cluster: &str) -> String {
    format!("{cluster}-0")
}

/// The objects of `cluster`, as this operator makes them.
///
/// # Errors
/// A setting is refused, or the object has no identity.
pub fn desired(cluster: &KrishivCluster, settings: &Settings) -> Result<Desired, SpecError> {
    check_settings(&cluster.spec.settings, settings)?;
    let owner = cluster
        .controller_owner_ref(&())
        .ok_or(SpecError::NoIdentity)?;
    let name = owner.name.clone();
    let selector = BTreeMap::from([
        (NAME_LABEL.to_owned(), CONTAINER.to_owned()),
        (INSTANCE_LABEL.to_owned(), name.clone()),
        (COMPONENT_LABEL.to_owned(), "coordinator".to_owned()),
    ]);
    let mut coordinator = selector.clone();
    coordinator.insert(COORDINATOR_LABEL.to_owned(), "0".to_owned());
    let copied = settings.copied(cluster);
    let meta = Meta {
        namespace: cluster.metadata.namespace.clone(),
        labels: with_copied(&copied, &selector),
        // The operator may not set `blockOwnerDeletion`: that needs the right to change the owner's finalizers.
        owner: OwnerReference {
            block_owner_deletion: None,
            ..owner
        },
    };

    let mut template = template(
        &cluster.spec,
        with_copied(&copied, &coordinator),
        &settings.image_repository,
    );
    // Taken before the two hashes are added, so that neither is part of it.
    let template_hash = hash(&template);
    let spec_hash = spec_hash(&cluster.spec);
    let metadata = template.metadata.get_or_insert_default();
    let annotations = metadata.annotations.get_or_insert_default();
    annotations.insert(TEMPLATE_ANNOTATION.to_owned(), template_hash.clone());
    annotations.insert(SPEC_ANNOTATION.to_owned(), spec_hash.clone());

    let nodes = ServiceSpec {
        cluster_ip: Some("None".to_owned()),
        publish_not_ready_addresses: Some(true),
        ..service(&selector)
    };
    let client = service(&selector);
    let set = StatefulSetSpec {
        // One coordinator for each set, whatever their number.
        replicas: Some(i32::from(!cluster.spec.suspend)),
        service_name: Some(nodes_name(&name)),
        // No difference for one pod, but it cannot change later, and coordinators that wait for a quorum must start
        // together.
        pod_management_policy: Some("Parallel".to_owned()),
        selector: LabelSelector {
            match_labels: Some(coordinator.clone()),
            ..LabelSelector::default()
        },
        template,
        // The StatefulSet controller never replaces a pod by itself: that waits for a drain.
        update_strategy: Some(StatefulSetUpdateStrategy {
            type_: Some("OnDelete".to_owned()),
            rolling_update: None,
        }),
        persistent_volume_claim_retention_policy: Some(
            StatefulSetPersistentVolumeClaimRetentionPolicy {
                when_deleted: Some("Retain".to_owned()),
                when_scaled: Some("Retain".to_owned()),
            },
        ),
        volume_claim_templates: cluster
            .spec
            .storage
            .as_ref()
            .map(|storage| vec![claim(storage, &coordinator)]),
        ..StatefulSetSpec::default()
    };
    Ok(Desired {
        nodes: Service {
            metadata: meta.of(nodes_name(&name), written_hash(&nodes, &copied)),
            spec: Some(nodes),
            status: None,
        },
        client: Service {
            metadata: meta.of(name.clone(), written_hash(&client, &copied)),
            spec: Some(client),
            status: None,
        },
        stateful_set: StatefulSet {
            metadata: ObjectMeta {
                labels: Some(with_copied(&copied, &coordinator)),
                ..meta.of(name, written_hash(&set, &copied))
            },
            spec: Some(set),
            status: None,
        },
        template_hash,
        spec_hash,
    })
}

fn check_settings(given: &BTreeMap<String, String>, settings: &Settings) -> Result<(), SpecError> {
    for (key, value) in given {
        let reserved = key == SHUTDOWN_TIMEOUT || RESERVED.iter().any(|r| key.starts_with(r));
        if reserved && !settings.allows(key, value) {
            return Err(SpecError::Reserved(key.clone()));
        }
        let known = key.starts_with("krishiv.") || key.starts_with("spark.");
        if !known || key.contains('=') {
            return Err(SpecError::NotASetting(key.clone()));
        }
    }
    Ok(())
}

struct Meta {
    namespace: Option<String>,
    labels: BTreeMap<String, String>,
    owner: OwnerReference,
}

impl Meta {
    fn of(&self, name: String, hash: String) -> ObjectMeta {
        ObjectMeta {
            name: Some(name),
            namespace: self.namespace.clone(),
            labels: Some(self.labels.clone()),
            annotations: Some(BTreeMap::from([(HASH_ANNOTATION.to_owned(), hash)])),
            owner_references: Some(vec![self.owner.clone()]),
            ..ObjectMeta::default()
        }
    }
}

fn labels(selector: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut labels = selector.clone();
    labels.insert(MANAGED_LABEL.to_owned(), MANAGER.to_owned());
    labels
}

/// The labels of an object, with those copied from the cluster. The operator's own win.
fn with_copied(
    copied: &BTreeMap<String, String>,
    selector: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut all = copied.clone();
    all.extend(labels(selector));
    all
}

/// The value of [`HASH_ANNOTATION`]. Copied labels are part of it, so that a change of one is written.
fn written_hash(spec: &impl Serialize, copied: &BTreeMap<String, String>) -> String {
    if copied.is_empty() {
        hash(spec)
    } else {
        hash(&(spec, copied))
    }
}

/// The hash of the spec without the fields that need no new pod.
fn spec_hash(spec: &KrishivClusterSpec) -> String {
    hash(&KrishivClusterSpec {
        coordinators: 1,
        suspend: false,
        suspend_reason: None,
        ..spec.clone()
    })
}

/// A hash of the object's JSON. It only has to differ when the object differs.
fn hash(value: &impl Serialize) -> String {
    // These types hold string keys only, so they always serialize; an empty text would only cost a write.
    let text = serde_json::to_vec(value).unwrap_or_default();
    let digest = Sha256::digest(text);
    digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

fn service(selector: &BTreeMap<String, String>) -> ServiceSpec {
    let port = |name: &str, port: i32| ServicePort {
        name: Some(name.to_owned()),
        port,
        target_port: Some(IntOrString::String(name.to_owned())),
        ..ServicePort::default()
    };
    ServiceSpec {
        selector: Some(selector.clone()),
        ports: Some(vec![
            port("connect", CONNECT_PORT),
            port("admin", ADMIN_PORT),
        ]),
        ..ServiceSpec::default()
    }
}

/// The claim for the volume. The API server refuses a change of it, so it gets no copied label.
fn claim(storage: &Storage, selector: &BTreeMap<String, String>) -> PersistentVolumeClaim {
    let size = BTreeMap::from([("storage".to_owned(), Quantity(storage.size.clone()))]);
    PersistentVolumeClaim {
        metadata: ObjectMeta {
            name: Some("data".to_owned()),
            labels: Some(labels(selector)),
            ..ObjectMeta::default()
        },
        spec: Some(PersistentVolumeClaimSpec {
            access_modes: Some(vec!["ReadWriteOnce".to_owned()]),
            storage_class_name: storage.class_name.clone(),
            resources: Some(VolumeResourceRequirements {
                requests: Some(size),
                limits: None,
            }),
            ..PersistentVolumeClaimSpec::default()
        }),
        status: None,
    }
}

fn template(
    spec: &KrishivClusterSpec,
    labels: BTreeMap<String, String>,
    image_repository: &str,
) -> PodTemplateSpec {
    let drain = spec.drain_grace_seconds;
    let version = BTreeMap::from([(VERSION_ANNOTATION.to_owned(), spec.version.clone())]);
    PodTemplateSpec {
        metadata: Some(ObjectMeta {
            labels: Some(labels),
            annotations: Some(version),
            ..ObjectMeta::default()
        }),
        spec: Some(PodSpec {
            containers: vec![container(spec, image_repository)],
            volumes: Some(volumes(spec)),
            security_context: Some(PodSecurityContext {
                run_as_non_root: Some(true),
                run_as_user: Some(IMAGE_ID),
                run_as_group: Some(IMAGE_ID),
                fs_group: Some(IMAGE_ID),
                fs_group_change_policy: Some("OnRootMismatch".to_owned()),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_owned(),
                    localhost_profile: None,
                }),
                ..PodSecurityContext::default()
            }),
            termination_grace_period_seconds: Some(drain.saturating_add(STOP_MARGIN)),
            automount_service_account_token: Some(false),
            enable_service_links: Some(false),
            ..PodSpec::default()
        }),
    }
}

fn container(spec: &KrishivClusterSpec, image_repository: &str) -> Container {
    let image = spec.image.clone();
    let mut args = vec![
        "server".to_owned(),
        "--conf".to_owned(),
        format!("{SHUTDOWN_TIMEOUT}={}s", spec.drain_grace_seconds),
    ];
    for (key, value) in &spec.settings {
        args.extend(["--conf".to_owned(), format!("{key}={value}")]);
    }
    // `$(NAME)` in an argument is replaced by Kubernetes; `$$` is a plain `$`.
    let args = args.into_iter().map(|a| a.replace('$', "$$")).collect();
    let env = |name: &str, value: &str| EnvVar {
        name: name.to_owned(),
        value: Some(value.to_owned()),
        value_from: None,
    };
    let env_from = spec.environment_secrets.iter().map(|name| EnvFromSource {
        secret_ref: Some(SecretEnvSource {
            name: name.clone(),
            optional: None,
        }),
        ..EnvFromSource::default()
    });
    let port = |name: &str, port: i32| ContainerPort {
        name: Some(name.to_owned()),
        container_port: port,
        ..ContainerPort::default()
    };
    let mount = |name: &str, path: &str, read_only: bool| VolumeMount {
        name: name.to_owned(),
        mount_path: path.to_owned(),
        read_only: read_only.then_some(true),
        ..VolumeMount::default()
    };
    let mut amounts = BTreeMap::from([
        ("cpu".to_owned(), Quantity(spec.resources.cpu.clone())),
        ("memory".to_owned(), Quantity(spec.resources.memory.clone())),
    ]);
    if let Some(disk) = &spec.resources.ephemeral_storage {
        amounts.insert("ephemeral-storage".to_owned(), Quantity(disk.clone()));
    }
    let mut variables = vec![
        env("KRISHIV_AUTH_TOKEN_FILE", &format!("{TOKEN_DIR}/token")),
        env("KRISHIV_TLS_DIR", TLS_DIR),
    ];
    if spec.settings.keys().any(|key| key.starts_with(AUTH)) {
        variables.push(env(KEEP_SECURITY, "true"));
    }
    Container {
        name: CONTAINER.to_owned(),
        image: Some(image.unwrap_or_else(|| format!("{image_repository}:{}", spec.version))),
        args: Some(args),
        env: Some(variables),
        env_from: (!spec.environment_secrets.is_empty()).then(|| env_from.collect()),
        ports: Some(vec![
            port("connect", CONNECT_PORT),
            port("admin", ADMIN_PORT),
        ]),
        resources: Some(ResourceRequirements {
            requests: Some(amounts.clone()),
            limits: Some(amounts),
            ..ResourceRequirements::default()
        }),
        volume_mounts: Some(vec![
            VolumeMount {
                sub_path: Some(DATA_FOLDER.to_owned()),
                ..mount("data", "/data", false)
            },
            mount("home", HOME, false),
            mount("tls", TLS_DIR, false),
            mount("tmp", "/tmp", false),
            mount("auth", TOKEN_DIR, true),
        ]),
        // Up to 5 minutes to start, then 30 seconds without an answer restart it.
        startup_probe: Some(probe("/healthz", 2, 150)),
        liveness_probe: Some(probe("/healthz", 10, 3)),
        readiness_probe: Some(probe("/readyz", 5, 2)),
        security_context: Some(SecurityContext {
            allow_privilege_escalation: Some(false),
            read_only_root_filesystem: Some(true),
            capabilities: Some(Capabilities {
                add: None,
                drop: Some(vec!["ALL".to_owned()]),
            }),
            ..SecurityContext::default()
        }),
        ..Container::default()
    }
}

fn probe(path: &str, period: i32, failures: i32) -> Probe {
    Probe {
        http_get: Some(HTTPGetAction {
            path: Some(path.to_owned()),
            port: IntOrString::String("admin".to_owned()),
            scheme: Some("HTTPS".to_owned()),
            ..HTTPGetAction::default()
        }),
        period_seconds: Some(period),
        failure_threshold: Some(failures),
        timeout_seconds: Some(3),
        ..Probe::default()
    }
}

fn volumes(spec: &KrishivClusterSpec) -> Vec<Volume> {
    let empty = |name: &str, medium: Option<&str>| Volume {
        name: name.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            medium: medium.map(str::to_owned),
            size_limit: None,
        }),
        ..Volume::default()
    };
    let mut all = vec![
        // The server's state and its spill files.
        empty("home", None),
        // The generated key and the copied token never reach a disk.
        empty("tls", Some("Memory")),
        empty("tmp", None),
        Volume {
            name: "auth".to_owned(),
            secret: Some(SecretVolumeSource {
                secret_name: Some(spec.auth_secret.name.clone()),
                items: Some(vec![KeyToPath {
                    key: spec.auth_secret.key.clone(),
                    path: "token".to_owned(),
                    mode: None,
                }]),
                default_mode: Some(0o440),
                optional: None,
            }),
            ..Volume::default()
        },
    ];
    if spec.storage.is_none() {
        all.push(empty("data", None));
    }
    all
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::json;

    use super::*;
    use crate::settings::Allowed;

    /// The settings of an operator that was given none but its image repository.
    pub(crate) fn settings() -> Settings {
        Settings {
            image_repository: "registry.example/krishiv".to_owned(),
            ..Settings::default()
        }
    }

    /// The same operator with another image repository.
    pub(crate) fn elsewhere() -> Settings {
        Settings {
            image_repository: "elsewhere/krishiv".to_owned(),
            ..Settings::default()
        }
    }

    /// A cluster `a` as the API server returns it.
    pub(crate) fn cluster() -> KrishivCluster {
        serde_json::from_value(json!({
            "apiVersion": "cluster.krishiv.ai/v1alpha1",
            "kind": "KrishivCluster",
            "metadata": {"name": "a", "namespace": "team", "uid": "uid-a", "generation": 3, "resourceVersion": "7"},
            "spec": {
                "version": "0.4.0",
                "resources": {"cpu": "2", "memory": "8Gi"},
                "storage": {"size": "10Gi"},
                "authSecret": {"name": "a-token"},
            },
        }))
        .unwrap()
    }

    /// The whole of what the operator writes. A change of the pod template makes every running pod outdated when the
    /// operator is upgraded, and a change of the spec hash also restarts it, so either must be deliberate.
    /// `KRISHIV_BLESS=1` writes the file.
    #[test]
    fn the_objects_are_the_golden_ones() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/objects.json");
        let mut cluster = cluster();
        cluster.spec.settings = [("krishiv.a".to_owned(), "$(B) $c".to_owned())].into();
        cluster.spec.environment_secrets = vec!["store".to_owned()];
        let all = desired(&cluster, &settings()).unwrap();
        let value = json!([all.nodes, all.client, all.stateful_set]);
        let text = serde_json::to_string_pretty(&value).unwrap() + "\n";
        if std::env::var_os("KRISHIV_BLESS").is_some() {
            std::fs::write(path, &text).unwrap();
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), text);
    }

    /// The API server refuses a change of these, and a volume that is lost with its set is a voter that is lost.
    #[test]
    fn the_fields_that_cannot_change_later_allow_more_coordinators() {
        let all = desired(&cluster(), &settings()).unwrap();
        let set = all.stateful_set.spec.unwrap();
        assert_eq!(set.pod_management_policy.as_deref(), Some("Parallel"));
        let selector = set.selector.match_labels.unwrap();
        assert_eq!(selector[COMPONENT_LABEL], "coordinator");
        assert_eq!(selector[COORDINATOR_LABEL], "0");
        // The Services find every coordinator.
        for service in [all.nodes, all.client] {
            let selector = service.spec.unwrap().selector.unwrap();
            assert_eq!(selector[COMPONENT_LABEL], "coordinator");
            assert!(!selector.contains_key(COORDINATOR_LABEL));
        }
        // Users' files are in a folder of the volume and not at its root.
        let pod = set.template.spec.unwrap();
        let mounts = pod.containers[0].volume_mounts.as_ref().unwrap();
        let data: Vec<_> = mounts.iter().filter(|m| m.name == "data").collect();
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].sub_path.as_deref(), Some("data"));
        let kept = set.persistent_volume_claim_retention_policy.unwrap();
        assert_eq!(kept.when_deleted.as_deref(), Some("Retain"));
        assert_eq!(kept.when_scaled.as_deref(), Some("Retain"));
    }

    #[test]
    fn suspend_changes_the_set_and_not_the_template() {
        let mut cluster = cluster();
        let running = desired(&cluster, &settings()).unwrap();
        cluster.spec.suspend = true;
        let stopped = desired(&cluster, &settings()).unwrap();
        assert_eq!(running.template_hash, stopped.template_hash);
        assert_ne!(running.stateful_set, stopped.stateful_set);
        assert_eq!(stopped.stateful_set.spec.unwrap().replicas, Some(0));
    }

    #[test]
    fn the_spec_hash_changes_only_with_what_needs_a_new_pod() {
        let mut cluster = cluster();
        let first = desired(&cluster, &settings()).unwrap();
        let moved = desired(&cluster, &elsewhere()).unwrap();
        assert_ne!(first.template_hash, moved.template_hash);
        assert_eq!(first.spec_hash, moved.spec_hash);
        cluster.spec.suspend = true;
        cluster.spec.suspend_reason = Some("IdleStop".to_owned());
        let stopped = desired(&cluster, &settings()).unwrap();
        assert_eq!(first.spec_hash, stopped.spec_hash);
        cluster.spec.resources.memory = "16Gi".to_owned();
        let resized = desired(&cluster, &settings()).unwrap();
        assert_ne!(first.spec_hash, resized.spec_hash);
    }

    #[test]
    fn an_image_replaces_the_repository_and_the_version_stays() {
        let mut cluster = cluster();
        cluster.spec.image = Some("other/krishiv@sha256:0".to_owned());
        let template = desired(&cluster, &settings()).unwrap().stateful_set.spec;
        let template = template.unwrap().template;
        let image = template.spec.unwrap().containers[0].image.clone();
        assert_eq!(image.as_deref(), Some("other/krishiv@sha256:0"));
        let annotations = template.metadata.unwrap().annotations.unwrap();
        assert_eq!(annotations[VERSION_ANNOTATION], "0.4.0");
    }

    #[test]
    fn the_operators_settings_and_other_keys_are_refused() {
        let refused = |key: &str| {
            let mut cluster = cluster();
            cluster.spec.settings = [(key.to_owned(), "x".to_owned())].into();
            desired(&cluster, &settings()).unwrap_err()
        };
        for key in [
            "krishiv.auth.tokens.b.secret",
            "krishiv.server.tls.certFile",
            "spark.connect.authenticate.token",
            SHUTDOWN_TIMEOUT,
        ] {
            assert_eq!(refused(key), SpecError::Reserved(key.to_owned()));
        }
        for key in ["--port", "krishiv.a=b"] {
            assert_eq!(refused(key), SpecError::NotASetting(key.to_owned()));
        }
    }

    /// Without storage the pod runs with its data on the node, and nothing asks for a volume.
    #[test]
    fn a_cluster_without_storage_has_no_volume_claim() {
        let mut cluster = cluster();
        cluster.spec.storage = None;
        let set = desired(&cluster, &settings()).unwrap().stateful_set.spec;
        let set = set.unwrap();
        assert_eq!(set.volume_claim_templates, None);
        let pod = set.template.spec.unwrap();
        let data: Vec<_> = pod
            .volumes
            .iter()
            .flatten()
            .filter(|volume| volume.name == "data")
            .collect();
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].empty_dir, Some(EmptyDirVolumeSource::default()));
        let mounts = pod.containers[0].volume_mounts.as_ref().unwrap();
        assert!(
            mounts
                .iter()
                .any(|m| m.name == "data" && m.mount_path == "/data")
        );
    }

    #[test]
    fn the_node_disk_is_requested_and_limited() {
        let mut cluster = cluster();
        cluster.spec.resources.ephemeral_storage = Some("20Gi".to_owned());
        let set = desired(&cluster, &settings()).unwrap().stateful_set.spec;
        let pod = set.unwrap().template.spec.unwrap();
        let resources = pod.containers[0].resources.clone().unwrap();
        let disk = Quantity("20Gi".to_owned());
        assert_eq!(resources.requests.unwrap()["ephemeral-storage"], disk);
        assert_eq!(resources.limits.unwrap()["ephemeral-storage"], disk);
    }

    /// The image leaves out its token and certificate when it sees such a setting, unless the variable is there.
    #[test]
    fn an_allowed_authentication_setting_keeps_the_token_and_the_certificate() {
        let key = "krishiv.auth.clientCertificates";
        let mut allowing = settings();
        allowing.allowed_settings = vec![Allowed::parse(&format!("{key}=optional")).unwrap()];
        let mut cluster = cluster();
        let env = |cluster: &KrishivCluster| {
            let set = desired(cluster, &allowing).unwrap().stateful_set.spec;
            let pod = set.unwrap().template.spec.unwrap();
            let env = pod.containers[0].env.clone().unwrap();
            env.into_iter().map(|v| v.name).collect::<Vec<_>>()
        };
        assert!(!env(&cluster).contains(&KEEP_SECURITY.to_owned()));
        cluster.spec.settings = [(key.to_owned(), "optional".to_owned())].into();
        assert!(env(&cluster).contains(&KEEP_SECURITY.to_owned()));
        let refused = desired(&cluster, &settings()).unwrap_err();
        assert_eq!(refused, SpecError::Reserved(key.to_owned()));
        cluster.spec.settings = [(key.to_owned(), "off".to_owned())].into();
        let refused = desired(&cluster, &allowing).unwrap_err();
        assert_eq!(refused, SpecError::Reserved(key.to_owned()));
    }

    /// A changed label is written and restarts no server, and the claim, which cannot change, does not carry it.
    #[test]
    fn copied_labels_are_on_the_services_the_set_and_the_pod() {
        let mut copying = settings();
        copying.copied_labels = vec![
            "example.com/org".to_owned(),
            "example.com/absent".to_owned(),
        ];
        let mut cluster = cluster();
        let mut objects = |org: &str| {
            let labels = [("example.com/org", org), ("example.com/other", "x")];
            let labels = labels.map(|(k, v)| (k.to_owned(), v.to_owned()));
            cluster.metadata.labels = Some(labels.into());
            desired(&cluster, &copying).unwrap()
        };
        let first = objects("one");
        let set = first.stateful_set.spec.clone().unwrap();
        for (metadata, count) in [
            (&first.nodes.metadata, 5),
            (&first.client.metadata, 5),
            (&first.stateful_set.metadata, 6),
            (set.template.metadata.as_ref().unwrap(), 6),
        ] {
            let labels = metadata.labels.as_ref().unwrap();
            assert_eq!(labels["example.com/org"], "one");
            assert_eq!(labels[MANAGED_LABEL], MANAGER);
            assert_eq!(labels.len(), count);
        }
        assert_eq!(set.selector.match_labels.unwrap().len(), 4);
        let claims = set.volume_claim_templates.unwrap();
        assert_eq!(claims[0].metadata.labels.as_ref().unwrap().len(), 5);

        let second = objects("two");
        let written = |object: &ObjectMeta| object.annotations.clone().unwrap();
        assert_ne!(
            written(&first.nodes.metadata),
            written(&second.nodes.metadata)
        );
        assert_ne!(first.template_hash, second.template_hash);
        assert_eq!(first.spec_hash, second.spec_hash);
    }
}
