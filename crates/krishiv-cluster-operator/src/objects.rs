// SPDX-License-Identifier: Apache-2.0
//! The objects one `KrishivCluster` asks for: a headless Service (the StatefulSet's `serviceName`, which cannot be
//! changed later), a Service for clients, and a StatefulSet of one pod, with a volume if the cluster has storage.

use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::{
    StatefulSet, StatefulSetPersistentVolumeClaimRetentionPolicy, StatefulSetSpec,
    StatefulSetUpdateStrategy,
};
use k8s_openapi::api::core::v1::{
    Capabilities, ConfigMapVolumeSource, Container, ContainerPort, EmptyDirVolumeSource,
    EnvFromSource, EnvVar, HTTPGetAction, KeyToPath, PersistentVolumeClaim,
    PersistentVolumeClaimSpec, PodSecurityContext, PodSpec, PodTemplateSpec, Probe,
    ResourceRequirements, SeccompProfile, SecretEnvSource, SecretVolumeSource, SecurityContext,
    Service, ServicePort, ServiceSpec, Toleration, Volume, VolumeMount, VolumeResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::Resource;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::crd::{KrishivCluster, KrishivClusterSpec, PodSettings, Storage, WhenDeleted};
use crate::settings::{Allowed, Settings, Version};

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
/// On a Service and a StatefulSet: the keys of the labels copied from the cluster, joined with `,`. A later write takes
/// off those that are no longer copied.
pub const COPIED_ANNOTATION: &str = "cluster.krishiv.ai/copied-labels";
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
const TRUST_DIR: &str = "/run/krishiv/trust";
const MEMBER_TOKEN_DIR: &str = "/run/krishiv/member-token";
const SETTINGS_DIR: &str = "/etc/krishiv/settings";
/// The key of the settings `ConfigMap` that holds the settings themselves.
const SETTINGS_KEY: &str = "engine.conf";
/// The folders under which queries may use local files. The image sets it, except when the certificate is an argument.
const LOCAL_ROOTS: &str = "krishiv.io.local.allowedRoots";
pub(crate) const SHUTDOWN_TIMEOUT: &str = "krishiv.server.shutdownTimeout";
/// What the names of the authentication settings start with.
pub(crate) const AUTH: &str = "krishiv.auth.";
/// The image sets these itself. It stops doing so when one is on the command line, unless [`KEEP_SECURITY`] is set.
const RESERVED: [&str; 3] = [AUTH, "krishiv.server.tls.", "spark.connect.authenticate."];
/// Two settings the Services and the probes depend on.
const CONNECT_PORT_SETTING: &str = "krishiv.connect.port";
const CLIENT_CERTIFICATES: &str = "krishiv.auth.clientCertificates";
/// The variable that makes the image add its own token and certificate although an argument sets authentication.
const KEEP_SECURITY: &str = "KRISHIV_KEEP_SECURITY";
/// The time a pod has past its drain grace. The server needs 15 seconds of it.
const STOP_MARGIN: i64 = 30;

/// The taint of a node that takes no new pods, because it is being drained.
const UNSCHEDULABLE: &str = "node.kubernetes.io/unschedulable";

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
    /// An image the install does not allow.
    #[error("the image `{0}` is not one that this operator may run")]
    Image(String),
    /// A version the install does not allow.
    #[error(
        "the version `{0}` is older than {1}, the oldest that this operator may run, or is not X.Y.Z"
    )]
    Version(String, Version),
    /// A Secret or `ConfigMap` of another name than the cluster's.
    #[error(
        "`{0}` cannot be named: this operator allows only Secrets and ConfigMaps named `{1}-` and one more part without a hyphen"
    )]
    Name(String, String),
    /// A toleration that would undo a drain, by its place in the list.
    #[error(
        "spec.pod.tolerations[{0}] would put the pod back on a node that is being drained, or keep it on one that is going away: name the key of the taint that is meant"
    )]
    Toleration(usize),
    /// An object that was not read from the API server.
    #[error("the object has no name or uid")]
    NoIdentity,
}

impl SpecError {
    /// The reason for the conditions of the cluster.
    #[must_use]
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Reserved(_) | Self::NotASetting(_) | Self::Toleration(_) | Self::NoIdentity => {
                "InvalidSpec"
            }
            Self::Image(_) => "ImageNotAllowed",
            Self::Version(..) => "VersionNotSupported",
            Self::Name(..) => "NameNotAllowed",
        }
    }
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
/// The install refuses a setting, the image, the version or a name, or the object has no identity.
pub fn desired(cluster: &KrishivCluster, settings: &Settings) -> Result<Desired, SpecError> {
    check_settings(&cluster.spec.settings, settings)?;
    check_tolerations(&cluster.spec.pod.tolerations)?;
    let owner = cluster
        .controller_owner_ref(&())
        .ok_or(SpecError::NoIdentity)?;
    let name = owner.name.clone();
    check_install(&cluster.spec, &name, settings)?;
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
        copied: (!copied.is_empty()).then(|| copied.keys().cloned().collect::<Vec<_>>().join(",")),
        // The operator may not set `blockOwnerDeletion`: that needs the right to change the owner's finalizers.
        owner: OwnerReference {
            block_owner_deletion: None,
            ..owner
        },
    };

    let mut template = template(
        &cluster.spec,
        with_copied(&copied, &coordinator),
        settings,
        &service_names(&name, cluster.metadata.namespace.as_deref()),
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
    let when_deleted = match cluster.spec.storage.as_ref().map(|s| s.when_deleted) {
        Some(WhenDeleted::Delete) => "Delete",
        Some(WhenDeleted::Retain) | None => "Retain",
    };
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
                when_deleted: Some(when_deleted.to_owned()),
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
        // The Services and the probes use fixed ports and always reach the server without a client
        // certificate: no list allows these.
        let fixed = key == CONNECT_PORT_SETTING
            || (key == CLIENT_CERTIFICATES && value.trim().eq_ignore_ascii_case("required"))
            || key == "spark.connect.authenticate.token";
        if fixed || reserved && !settings.allows(key, value) {
            return Err(SpecError::Reserved(key.clone()));
        }
        let known = key.starts_with("krishiv.") || key.starts_with("spark.");
        if !known || key.contains('=') {
            return Err(SpecError::NotASetting(key.clone()));
        }
    }
    Ok(())
}

/// The definition has the same rules; this holds them under an older one too.
fn check_tolerations(tolerations: &[Toleration]) -> Result<(), SpecError> {
    let undoes_a_drain = |toleration: &Toleration| {
        // Kubernetes reads an empty text as an absent one.
        let effect = toleration.effect.as_deref().unwrap_or_default();
        match toleration.key.as_deref().unwrap_or_default() {
            "" => effect != "PreferNoSchedule",
            UNSCHEDULABLE => matches!(effect, "" | "NoSchedule"),
            _ => false,
        }
    };
    match tolerations.iter().position(undoes_a_drain) {
        Some(index) => Err(SpecError::Toleration(index)),
        None => Ok(()),
    }
}

/// Checks what the install decides: images, versions and the names of Secrets and `ConfigMap`s.
fn check_install(
    spec: &KrishivClusterSpec,
    cluster: &str,
    settings: &Settings,
) -> Result<(), SpecError> {
    if let Some(image) = spec.image.as_ref().filter(|i| !settings.allows_image(i)) {
        return Err(SpecError::Image(image.clone()));
    }
    if let Some(lowest) = settings.lowest_version
        && !settings.allows_version(&spec.version)
    {
        return Err(SpecError::Version(spec.version.clone(), lowest));
    }
    let names = spec
        .auth_secret
        .iter()
        .map(|secret| &secret.name)
        .chain(&spec.trust_secret)
        .chain(&spec.member_token_secret)
        .chain(&spec.settings_config_map)
        .chain(&spec.environment_secrets);
    for name in names {
        if !settings.allows_name(cluster, name) {
            return Err(SpecError::Name(name.clone(), cluster.to_owned()));
        }
    }
    Ok(())
}

/// The names clients and the operator reach the pod under, for the certificate the server makes itself.
fn service_names(cluster: &str, namespace: Option<&str>) -> String {
    let namespace = namespace.unwrap_or("default");
    let nodes = nodes_name(cluster);
    let pod = pod_name(cluster);
    [cluster.to_owned(), format!("{pod}.{nodes}")]
        .iter()
        .flat_map(|name| {
            [
                name.clone(),
                format!("{name}.{namespace}"),
                format!("{name}.{namespace}.svc"),
                format!("{name}.{namespace}.svc.cluster.local"),
            ]
        })
        .collect::<Vec<_>>()
        .join(",")
}

struct Meta {
    namespace: Option<String>,
    labels: BTreeMap<String, String>,
    /// The value of [`COPIED_ANNOTATION`], when labels are copied.
    copied: Option<String>,
    owner: OwnerReference,
}

impl Meta {
    fn of(&self, name: String, hash: String) -> ObjectMeta {
        ObjectMeta {
            name: Some(name),
            namespace: self.namespace.clone(),
            labels: Some(self.labels.clone()),
            annotations: Some(
                [(HASH_ANNOTATION.to_owned(), hash)]
                    .into_iter()
                    .chain(
                        self.copied
                            .clone()
                            .map(|keys| (COPIED_ANNOTATION.to_owned(), keys)),
                    )
                    .collect(),
            ),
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
        storage: spec.storage.clone().map(|storage| Storage {
            when_deleted: WhenDeleted::Retain,
            ..storage
        }),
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
    settings: &Settings,
    names: &str,
) -> PodTemplateSpec {
    let drain = spec.drain_grace_seconds;
    let PodSettings {
        node_selector,
        tolerations,
        runtime_class_name,
    } = spec.pod.clone();
    let version = BTreeMap::from([(VERSION_ANNOTATION.to_owned(), spec.version.clone())]);
    PodTemplateSpec {
        metadata: Some(ObjectMeta {
            labels: Some(labels),
            annotations: Some(version),
            ..ObjectMeta::default()
        }),
        spec: Some(PodSpec {
            containers: vec![container(spec, settings, names)],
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
            // Left out when empty: an empty one would change the template of every pod.
            node_selector: (!node_selector.is_empty()).then_some(node_selector),
            tolerations: (!tolerations.is_empty()).then_some(tolerations),
            runtime_class_name,
            ..PodSpec::default()
        }),
    }
}

/// The arguments of the server.
fn arguments(spec: &KrishivClusterSpec) -> Vec<String> {
    let mut args = vec![
        "server".to_owned(),
        "--conf".to_owned(),
        format!("{SHUTDOWN_TIMEOUT}={}s", spec.drain_grace_seconds),
    ];
    let mut set = |key: &str, value: &str| {
        args.extend(["--conf".to_owned(), format!("{key}={value}")]);
    };
    if spec.auth_secret.is_none() && spec.trust_secret.is_some() {
        // With a certificate among its arguments the image adds no token, no certificate and no folder for local files.
        // The server itself then refuses to start unless the settings name another way to sign in.
        set(
            "krishiv.server.tls.certFile",
            &format!("{TRUST_DIR}/cert.pem"),
        );
        set(
            "krishiv.server.tls.keyFile",
            &format!("{TRUST_DIR}/key.pem"),
        );
        if !spec.settings.contains_key(LOCAL_ROOTS) {
            set(LOCAL_ROOTS, "/data");
        }
    }
    for (key, value) in &spec.settings {
        set(key, value);
    }
    args.iter().map(|a| plain(a)).collect()
}

/// `$(NAME)` in an argument or a variable is replaced by Kubernetes; `$$` is a plain `$`.
fn plain(text: &str) -> String {
    text.replace('$', "$$")
}

/// The variables the image's entry point reads.
fn variables(spec: &KrishivClusterSpec, settings: &Settings, names: &str) -> Vec<EnvVar> {
    let env = |name: &str, value: &str| EnvVar {
        name: name.to_owned(),
        value: Some(plain(value)),
        value_from: None,
    };
    let mut all = Vec::new();
    if spec.auth_secret.is_some() {
        all.push(env(
            "KRISHIV_AUTH_TOKEN_FILE",
            &format!("{TOKEN_DIR}/token"),
        ));
        if !spec.environment_secrets.is_empty() {
            // An empty variable counts as unset: one from `environmentSecrets` must not replace the token.
            all.push(env("KRISHIV_AUTH_TOKEN", ""));
        }
    }
    all.push(env("KRISHIV_TLS_DIR", TLS_DIR));
    if spec.trust_secret.is_none() {
        all.push(env("KRISHIV_TLS_NAMES", names));
    } else if spec.auth_secret.is_some() {
        all.push(env("KRISHIV_TLS_CERT", &format!("{TRUST_DIR}/cert.pem")));
        all.push(env("KRISHIV_TLS_KEY", &format!("{TRUST_DIR}/key.pem")));
    }
    let from_file = spec.settings_config_map.is_some();
    if spec.auth_secret.is_some()
        && (from_file || spec.settings.keys().any(|key| key.starts_with(AUTH)))
    {
        all.push(env(KEEP_SECURITY, "true"));
    }
    if from_file || !spec.environment_secrets.is_empty() {
        // Set even when empty: a variable from `environmentSecrets` must not name a file or widen what is allowed.
        let file = format!("{SETTINGS_DIR}/{SETTINGS_KEY}");
        let allowed: Vec<String> = settings
            .allowed_settings
            .iter()
            .map(Allowed::to_string)
            .collect();
        all.push(env(
            "KRISHIV_SETTINGS_FILE",
            if from_file { &file } else { "" },
        ));
        all.push(env("KRISHIV_SETTINGS_ALLOWED", &allowed.join("\n")));
    }
    all
}

fn container(spec: &KrishivClusterSpec, settings: &Settings, names: &str) -> Container {
    let image = spec.image.clone();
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
    let mut mounts = vec![
        VolumeMount {
            sub_path: Some(DATA_FOLDER.to_owned()),
            ..mount("data", "/data", false)
        },
        mount("home", HOME, false),
        mount("tls", TLS_DIR, false),
        mount("tmp", "/tmp", false),
    ];
    // Whole folders: Kubernetes never renews a file that is mounted by `subPath`.
    let given = [
        (spec.auth_secret.is_some(), "auth", TOKEN_DIR),
        (spec.trust_secret.is_some(), "trust", TRUST_DIR),
        (
            spec.member_token_secret.is_some(),
            "member-token",
            MEMBER_TOKEN_DIR,
        ),
        (spec.settings_config_map.is_some(), "settings", SETTINGS_DIR),
    ];
    let given = given.iter().filter(|(is_given, ..)| *is_given);
    mounts.extend(given.map(|(_, name, path)| mount(name, path, true)));
    Container {
        name: CONTAINER.to_owned(),
        image: Some(
            image.unwrap_or_else(|| format!("{}:{}", settings.image_repository, spec.version)),
        ),
        args: Some(arguments(spec)),
        env: Some(variables(spec, settings, names)),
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
        volume_mounts: Some(mounts),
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
    ];
    let secret = |volume: &str, name: &str, items: Option<Vec<KeyToPath>>| Volume {
        name: volume.to_owned(),
        secret: Some(SecretVolumeSource {
            secret_name: Some(name.to_owned()),
            items,
            default_mode: Some(0o440),
            optional: None,
        }),
        ..Volume::default()
    };
    if let Some(auth) = &spec.auth_secret {
        let token = KeyToPath {
            key: auth.key.clone(),
            path: "token".to_owned(),
            mode: None,
        };
        all.push(secret("auth", &auth.name, Some(vec![token])));
    }
    if let Some(name) = &spec.trust_secret {
        all.push(secret("trust", name, None));
    }
    if let Some(name) = &spec.member_token_secret {
        all.push(secret("member-token", name, None));
    }
    if let Some(name) = &spec.settings_config_map {
        all.push(Volume {
            name: "settings".to_owned(),
            config_map: Some(ConfigMapVolumeSource {
                name: name.clone(),
                ..ConfigMapVolumeSource::default()
            }),
            ..Volume::default()
        });
    }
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
            "krishiv.connect.port",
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
        // The kubelet's probes present no client certificate, so no allow list allows requiring one.
        allowing.allowed_settings = vec![Allowed::parse(&format!("{key}=required")).unwrap()];
        cluster.spec.settings = [(key.to_owned(), "required".to_owned())].into();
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

    /// A cluster with `fields` added to the spec of [`cluster`]; `null` removes one.
    fn cluster_with(fields: &serde_json::Value) -> KrishivCluster {
        let mut json = serde_json::to_value(cluster()).unwrap();
        let spec = json["spec"].as_object_mut().unwrap();
        for (key, value) in fields.as_object().unwrap() {
            if value.is_null() {
                spec.remove(key);
            } else {
                spec.insert(key.clone(), value.clone());
            }
        }
        serde_json::from_value(json).unwrap()
    }

    fn pod_of(cluster: &KrishivCluster, settings: &Settings) -> PodSpec {
        let set = desired(cluster, settings).unwrap().stateful_set;
        set.spec.unwrap().template.spec.unwrap()
    }

    fn variable(container: &Container, name: &str) -> Option<String> {
        let mut all = container.env.iter().flatten();
        all.find(|v| v.name == name).and_then(|v| v.value.clone())
    }

    #[test]
    fn a_trust_secret_replaces_the_token_and_the_own_certificate() {
        let cluster = cluster_with(&serde_json::json!({
            "authSecret": null, "trustSecret": "a-trust", "memberTokenSecret": "a-tok"
        }));
        let pod = pod_of(&cluster, &settings());
        let volumes = pod.volumes.unwrap();
        assert!(volumes.iter().all(|v| v.name != "auth"));
        for (volume, name) in [("trust", "a-trust"), ("member-token", "a-tok")] {
            let volume = volumes.iter().find(|v| v.name == volume).unwrap();
            let secret = volume.secret.as_ref().unwrap();
            assert_eq!(secret.secret_name.as_deref(), Some(name));
            assert_eq!((secret.default_mode, &secret.items), (Some(0o440), &None));
        }
        let container = &pod.containers[0];
        let mounts = container.volume_mounts.as_ref().unwrap();
        for name in ["trust", "member-token"] {
            let mount = mounts.iter().find(|m| m.name == name).unwrap();
            assert_eq!((mount.read_only, &mount.sub_path), (Some(true), &None));
        }
        let args = container.args.as_ref().unwrap();
        for arg in [
            "krishiv.server.tls.certFile=/run/krishiv/trust/cert.pem",
            "krishiv.server.tls.keyFile=/run/krishiv/trust/key.pem",
            "krishiv.io.local.allowedRoots=/data",
        ] {
            assert!(args.iter().any(|a| a == arg), "{arg}");
        }
        for name in [
            "KRISHIV_AUTH_TOKEN_FILE",
            "KRISHIV_TLS_CERT",
            "KRISHIV_TLS_NAMES",
            KEEP_SECURITY,
        ] {
            assert_eq!(variable(container, name), None, "{name}");
        }
    }

    #[test]
    fn a_trust_secret_beside_a_token_is_the_servers_certificate() {
        let cluster = cluster_with(&serde_json::json!({"trustSecret": "a-trust"}));
        let pod = pod_of(&cluster, &settings());
        let container = &pod.containers[0];
        assert_eq!(
            variable(container, "KRISHIV_TLS_CERT").as_deref(),
            Some("/run/krishiv/trust/cert.pem")
        );
        assert!(variable(container, "KRISHIV_AUTH_TOKEN_FILE").is_some());
        let args = container.args.as_ref().unwrap();
        assert!(args.iter().all(|a| !a.contains("krishiv.server.tls.")));
    }

    #[test]
    fn a_settings_file_is_read_under_the_rules_of_the_install() {
        let cluster = cluster_with(&serde_json::json!({"settingsConfigMap": "a-cfg"}));
        let settings = Settings {
            allowed_settings: vec![
                Allowed::parse("krishiv.auth.clientCa").unwrap(),
                Allowed::parse("krishiv.auth.roles.*").unwrap(),
            ],
            ..settings()
        };
        let pod = pod_of(&cluster, &settings);
        let container = &pod.containers[0];
        assert_eq!(
            variable(container, "KRISHIV_SETTINGS_FILE").as_deref(),
            Some("/etc/krishiv/settings/engine.conf")
        );
        assert_eq!(
            variable(container, "KRISHIV_SETTINGS_ALLOWED").as_deref(),
            Some("krishiv.auth.clientCa\nkrishiv.auth.roles.*")
        );
        assert_eq!(variable(container, KEEP_SECURITY).as_deref(), Some("true"));
    }

    #[test]
    fn a_secret_of_variables_cannot_name_a_settings_file() {
        let cluster = cluster_with(&serde_json::json!({"environmentSecrets": ["a-env"]}));
        let pod = pod_of(&cluster, &settings());
        for name in ["KRISHIV_SETTINGS_FILE", "KRISHIV_SETTINGS_ALLOWED"] {
            assert_eq!(variable(&pod.containers[0], name).as_deref(), Some(""));
        }
    }

    #[test]
    fn a_volume_goes_with_its_cluster_only_when_asked() {
        let policy = |cluster: &KrishivCluster| {
            let desired = desired(cluster, &settings()).unwrap();
            let set = desired.stateful_set.spec.unwrap();
            let policy = set.persistent_volume_claim_retention_policy.unwrap();
            assert_eq!(policy.when_scaled.as_deref(), Some("Retain"));
            (policy.when_deleted.unwrap(), desired.spec_hash)
        };
        let (kept, hash) = policy(&cluster());
        let gone = cluster_with(
            &serde_json::json!({"storage": {"size": "10Gi", "whenDeleted": "Delete"}}),
        );
        assert_eq!(kept, "Retain");
        assert_eq!(policy(&gone), ("Delete".to_owned(), hash));
    }

    #[test]
    fn the_install_limits_images_versions_and_names() {
        let limited = Settings {
            image_prefixes: vec!["example.com/".to_owned()],
            lowest_version: Some(Version::parse("0.4.0").unwrap()),
            bind_names: true,
            ..settings()
        };
        let name = cluster().metadata.name.unwrap();
        let own = serde_json::json!({"name": format!("{name}-token")});
        let reason = |fields: serde_json::Value| {
            let mut fields = fields;
            if fields.get("authSecret").is_none() {
                fields["authSecret"] = own.clone();
            }
            desired(&cluster_with(&fields), &limited)
                .err()
                .map(|e| e.reason())
        };
        assert_eq!(reason(serde_json::json!({})), None);
        assert_eq!(
            reason(serde_json::json!({"image": "example.com/k:1"})),
            None
        );
        for (fields, expected) in [
            (
                serde_json::json!({"image": "example.org/k:1"}),
                "ImageNotAllowed",
            ),
            (
                serde_json::json!({"version": "0.3.9"}),
                "VersionNotSupported",
            ),
            (
                serde_json::json!({"authSecret": {"name": "other"}}),
                "NameNotAllowed",
            ),
            (
                serde_json::json!({"trustSecret": "other"}),
                "NameNotAllowed",
            ),
            (
                serde_json::json!({"memberTokenSecret": "other"}),
                "NameNotAllowed",
            ),
            (
                serde_json::json!({"settingsConfigMap": "other"}),
                "NameNotAllowed",
            ),
            (
                serde_json::json!({"environmentSecrets": ["other"]}),
                "NameNotAllowed",
            ),
        ] {
            assert_eq!(reason(fields.clone()), Some(expected), "{fields}");
        }
    }

    #[test]
    fn the_pod_gets_its_placement() {
        let tolerations = json!([
            {"key": "example.com/group", "operator": "Equal", "value": "a", "effect": "NoSchedule"},
            {"key": "example.com/spot", "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 60},
        ]);
        let placed = cluster_with(&json!({"pod": {
            "nodeSelector": {"example.com/group": "a"},
            "tolerations": tolerations,
            "runtimeClassName": "sandbox",
        }}));
        let pod = pod_of(&placed, &settings());
        let selector = pod.node_selector.unwrap();
        assert_eq!(
            selector,
            [("example.com/group".to_owned(), "a".to_owned())].into()
        );
        assert_eq!(json!(pod.tolerations), tolerations);
        assert_eq!(pod.runtime_class_name.as_deref(), Some("sandbox"));
        // The default account's token stays out of the pod wherever it runs.
        assert_eq!(pod.automount_service_account_token, Some(false));
    }

    /// The golden file holds the hashes of a cluster without `pod`; an empty one is the same.
    #[test]
    fn each_placement_field_needs_a_new_pod_and_an_empty_one_does_not() {
        let hashes = |pod: serde_json::Value| {
            let all = desired(&cluster_with(&json!({ "pod": pod })), &settings()).unwrap();
            (all.spec_hash, all.template_hash)
        };
        let first = hashes(json!(null));
        for same in [
            json!({}),
            json!({"nodeSelector": {}, "tolerations": [], "runtimeClassName": null}),
        ] {
            assert_eq!(hashes(same), first);
        }
        for pod in [
            json!({"nodeSelector": {"a": "b"}}),
            json!({"tolerations": [{"key": "a", "operator": "Exists"}]}),
            json!({"runtimeClassName": "sandbox"}),
        ] {
            let (spec, template) = hashes(pod.clone());
            assert_ne!(spec, first.0, "{pod}");
            assert_ne!(template, first.1, "{pod}");
        }
    }

    #[test]
    fn a_toleration_that_undoes_a_drain_is_refused() {
        let check = |toleration: serde_json::Value| {
            let good = json!({"key": "example.com/a", "operator": "Exists"});
            let fields = json!({"pod": {"tolerations": [good, toleration]}});
            desired(&cluster_with(&fields), &settings()).map(|_| ())
        };
        let node = UNSCHEDULABLE;
        for refused in [
            json!({"key": node, "operator": "Exists", "effect": "NoSchedule"}),
            json!({"key": node, "operator": "Exists"}),
            json!({"key": node, "operator": "Exists", "effect": ""}),
            json!({"operator": "Exists"}),
            json!({"key": "", "operator": "Exists"}),
            json!({"operator": "Exists", "effect": "NoSchedule"}),
            json!({"operator": "Exists", "effect": "NoExecute"}),
        ] {
            let error = check(refused.clone()).unwrap_err();
            assert_eq!(error, SpecError::Toleration(1), "{refused}");
            assert_eq!(error.reason(), "InvalidSpec");
        }
        for allowed in [
            json!({"key": "example.com/a", "operator": "Exists"}),
            json!({"key": node, "operator": "Exists", "effect": "NoExecute"}),
            json!({"operator": "Exists", "effect": "PreferNoSchedule"}),
        ] {
            assert_eq!(check(allowed.clone()), Ok(()), "{allowed}");
        }
    }

    #[test]
    fn the_own_certificate_names_the_services() {
        let pod = pod_of(&cluster(), &settings());
        let names = variable(&pod.containers[0], "KRISHIV_TLS_NAMES").unwrap();
        let cluster = cluster().metadata;
        let (name, namespace) = (cluster.name.unwrap(), cluster.namespace.unwrap());
        let names: Vec<&str> = names.split(',').collect();
        assert!(names.contains(&format!("{name}.{namespace}.svc").as_str()));
        assert!(names.contains(&format!("{name}-0.{name}-nodes.{namespace}.svc").as_str()));
    }
}
