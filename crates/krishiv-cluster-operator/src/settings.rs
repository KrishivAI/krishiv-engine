// SPDX-License-Identifier: Apache-2.0
//! What whoever installs the operator decides for every cluster it runs: which images and versions may run, which
//! authentication settings a cluster may give, which Secrets it may name, which labels are copied, and which clusters
//! are the operator's.

use std::collections::BTreeMap;
use std::fmt;

use kube::ResourceExt;

use crate::crd::KrishivCluster;
use crate::objects::{
    AUTH, COMPONENT_LABEL, INSTANCE_LABEL, MANAGED_LABEL, NAME_LABEL, OWN_PREFIX,
};

/// What the names of the token settings start with. The image writes them for the token of the cluster's Secret, so
/// they can never be allowed.
const TOKENS: &str = "krishiv.auth.tokens.";

/// The settings of one install.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Settings {
    /// Where the server images are.
    pub image_repository: String,
    /// The authentication settings a cluster may give in `spec.settings`.
    pub allowed_settings: Vec<Allowed>,
    /// The keys of the cluster's labels that are copied to its Services, StatefulSet and pod.
    pub copied_labels: Vec<String>,
    /// The label a cluster needs to be this operator's. Every cluster of the namespace is, without it.
    pub cluster_label: Option<ClusterLabel>,
    /// What `spec.image` may start with. Empty allows every image.
    pub image_prefixes: Vec<String>,
    /// The oldest version a cluster may run.
    pub lowest_version: Option<Version>,
    /// Whether a cluster may name only Secrets and `ConfigMap`s that carry its own name.
    pub bind_names: bool,
}

impl Settings {
    /// Whether a cluster may run `image`. The operator's own repository is always allowed. A prefix ends where a part
    /// of the reference ends, so `example.com/krishiv` does not allow `example.com/krishiv-other`.
    #[must_use]
    pub fn allows_image(&self, image: &str) -> bool {
        let own = image
            .strip_prefix(&self.image_repository)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with([':', '@']));
        let covers = |prefix: &String| {
            image.strip_prefix(prefix).is_some_and(|rest| {
                prefix.ends_with('/') || rest.is_empty() || rest.starts_with(['/', ':', '@'])
            })
        };
        self.image_prefixes.is_empty() || own || self.image_prefixes.iter().any(covers)
    }

    /// Whether a cluster may run `version`. With a lowest version, one that is not `X.Y.Z` or `X.Y.Z-SUFFIX` is
    /// refused, and one with a suffix is older than the same numbers without it.
    #[must_use]
    pub fn allows_version(&self, version: &str) -> bool {
        self.lowest_version.is_none_or(|lowest| {
            let (numbers, suffix) = version
                .split_once('-')
                .map_or((version, false), |(numbers, _)| (numbers, true));
            Version::parse(numbers)
                .is_ok_and(|given| given > lowest || (given == lowest && !suffix))
        })
    }

    /// Whether `cluster` may name the Secret or `ConfigMap` `name`. With `bind_names` that is `<cluster>-<rest>`, where
    /// the rest holds no hyphen: otherwise the cluster `a` could name what belongs to the cluster `a-b`.
    #[must_use]
    pub fn allows_name(&self, cluster: &str, name: &str) -> bool {
        let rest = name
            .strip_prefix(cluster)
            .and_then(|rest| rest.strip_prefix('-'));
        !self.bind_names || rest.is_some_and(|rest| !rest.is_empty() && !rest.contains('-'))
    }

    /// Whether a cluster may set `key` to `value`, although the setting is reserved.
    #[must_use]
    pub fn allows(&self, key: &str, value: &str) -> bool {
        self.allowed_settings.iter().any(|a| a.covers(key, value))
    }

    /// The labels of `cluster` to copy. A label the cluster does not have is left out.
    #[must_use]
    pub fn copied(&self, cluster: &KrishivCluster) -> BTreeMap<String, String> {
        let labels = cluster.labels();
        self.copied_labels
            .iter()
            .filter_map(|key| labels.get_key_value(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    /// Whether a cluster with these labels is this operator's.
    #[must_use]
    pub fn selects(&self, labels: &BTreeMap<String, String>) -> bool {
        self.cluster_label
            .as_ref()
            .is_none_or(|own| labels.get(&own.key) == Some(&own.value))
    }
}

/// A version of the server without a suffix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version(u64, u64, u64);

impl Version {
    /// Reads `X.Y.Z`.
    ///
    /// # Errors
    /// It is not three numbers with dots between them.
    pub fn parse(text: &str) -> Result<Self, String> {
        let number = |part: &str| {
            let digits = part.bytes().all(|b| b.is_ascii_digit());
            part.parse::<u64>().ok().filter(|_| digits)
        };
        let parts: Option<Vec<u64>> = text.split('.').map(number).collect();
        match parts.as_deref() {
            Some([major, minor, patch]) => Ok(Self(*major, *minor, *patch)),
            _ => Err(format!("{text:?} is not a version X.Y.Z")),
        }
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.0, self.1, self.2)
    }
}

/// Reads the start of an image reference.
///
/// # Errors
/// It is empty or holds a space.
pub fn image_prefix(text: &str) -> Result<String, String> {
    if text.is_empty() || text.contains(char::is_whitespace) {
        return Err(format!("{text:?} is not the start of an image reference"));
    }
    Ok(text.to_owned())
}

/// An authentication setting, or a group of them, that a cluster may give.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Allowed(Form);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Form {
    /// Any value of the setting with this name.
    Name(String),
    /// Any value of the settings whose names start with this and are longer. It ends with a dot.
    Prefix(String),
    /// This one value of the setting with this name.
    Value(String, String),
}

impl Allowed {
    /// Reads `NAME`, `PREFIX.*` or `NAME=VALUE`.
    ///
    /// # Errors
    /// It is not an authentication setting, or it covers a token setting, which is the operator's.
    pub fn parse(text: &str) -> Result<Self, String> {
        let (form, name) = if let Some((name, value)) = text.split_once('=') {
            (Form::Value(name.to_owned(), value.to_owned()), name)
        } else if let Some(prefix) = text.strip_suffix('*').filter(|p| p.ends_with('.')) {
            (Form::Prefix(prefix.to_owned()), prefix)
        } else {
            (Form::Name(text.to_owned()), text)
        };
        let known = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_');
        // `krishiv.auth.*` would cover the token settings, and is refused as too short.
        if name.len() <= AUTH.len() || !name.starts_with(AUTH) || !name.chars().all(known) {
            return Err(format!(
                "{text:?} is not NAME, PREFIX.* or NAME=VALUE of a setting under {AUTH}"
            ));
        }
        if name.starts_with(TOKENS) {
            return Err(format!(
                "{text:?}: the settings under {TOKENS} are the operator's"
            ));
        }
        Ok(Self(form))
    }

    fn covers(&self, key: &str, value: &str) -> bool {
        match &self.0 {
            Form::Name(name) => key == name,
            Form::Prefix(prefix) => key.len() > prefix.len() && key.starts_with(prefix),
            Form::Value(name, only) => key == name && value == only,
        }
    }
}

/// Prints what [`Allowed::parse`] reads.
impl fmt::Display for Allowed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Form::Name(name) => f.write_str(name),
            Form::Prefix(prefix) => write!(f, "{prefix}*"),
            Form::Value(name, only) => write!(f, "{name}={only}"),
        }
    }
}

/// Reads the key of a label to copy.
///
/// # Errors
/// It is not a label's key, or it is a label the operator sets itself.
pub fn copied_label(key: &str) -> Result<String, String> {
    let own = [NAME_LABEL, INSTANCE_LABEL, COMPONENT_LABEL, MANAGED_LABEL];
    if own.contains(&key) || key.starts_with(OWN_PREFIX) {
        return Err(format!("the label {key} is the operator's"));
    }
    if !is_label_key(key) {
        return Err(format!("{key:?} is not the key of a label"));
    }
    Ok(key.to_owned())
}

/// The label that makes a cluster this operator's. It prints as a label selector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterLabel {
    key: String,
    value: String,
}

impl ClusterLabel {
    /// Reads `KEY=VALUE`.
    ///
    /// # Errors
    /// It is not one label with a value.
    pub fn parse(text: &str) -> Result<Self, String> {
        match text.split_once('=') {
            Some((key, value)) if is_label_key(key) && is_label_name(value) => Ok(Self {
                key: key.to_owned(),
                value: value.to_owned(),
            }),
            _ => Err(format!("{text:?} is not KEY=VALUE of a label")),
        }
    }
}

impl std::fmt::Display for ClusterLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}={}", self.key, self.value)
    }
}

/// `[prefix/]name`, as Kubernetes checks it. The API server checks the prefix more closely.
fn is_label_key(key: &str) -> bool {
    match key.split_once('/') {
        Some((prefix, name)) => {
            let known = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || ".-".contains(c);
            (1..=253).contains(&prefix.len()) && prefix.chars().all(known) && is_label_name(name)
        }
        None => is_label_name(key),
    }
}

/// The name part of a label's key, or a label's value that is not empty.
fn is_label_name(name: &str) -> bool {
    let ends = |c: Option<char>| c.is_some_and(|c| c.is_ascii_alphanumeric());
    name.len() <= 63
        && ends(name.chars().next())
        && ends(name.chars().next_back())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowing(all: &[&str]) -> Settings {
        Settings {
            allowed_settings: all.iter().map(|a| Allowed::parse(a).unwrap()).collect(),
            ..Settings::default()
        }
    }

    #[test]
    fn an_allowed_setting_is_a_name_a_prefix_or_one_value() {
        let settings = allowing(&[
            "krishiv.auth.clientCa",
            "krishiv.auth.mtls.*",
            "krishiv.auth.clientCertificates=optional",
        ]);
        assert!(settings.allows("krishiv.auth.clientCa", "/a"));
        assert!(!settings.allows("krishiv.auth.clientCa2", "/a"));
        assert!(settings.allows("krishiv.auth.mtls.principal", "cn"));
        assert!(!settings.allows("krishiv.auth.mtls.", "cn"));
        assert!(!settings.allows("krishiv.auth.mtlsx", "cn"));
        assert!(settings.allows("krishiv.auth.clientCertificates", "optional"));
        assert!(!settings.allows("krishiv.auth.clientCertificates", "none"));
        assert!(!Settings::default().allows("krishiv.auth.clientCa", "/a"));
    }

    #[test]
    fn only_authentication_settings_that_are_not_tokens_can_be_allowed() {
        for refused in [
            "",
            "*",
            "krishiv.*",
            "krishiv.auth.",
            "krishiv.auth.*",
            "krishiv.auth.mtls*",
            "krishiv.auth.tokens.*",
            "krishiv.auth.tokens.admin.*",
            "krishiv.auth.tokens.admin=x",
            "krishiv.server.tls.cert",
            "krishiv.auth.a b",
        ] {
            assert!(Allowed::parse(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_label_of_the_operator_is_not_copied() {
        assert_eq!(copied_label("krishiv.ai/org").unwrap(), "krishiv.ai/org");
        assert_eq!(copied_label("team").unwrap(), "team");
        for refused in [
            INSTANCE_LABEL,
            MANAGED_LABEL,
            "cluster.krishiv.ai/coordinator",
            "cluster.krishiv.ai/later",
            "",
            "a/",
            "/a",
            "a/b/c",
            "A/b",
            "-a",
        ] {
            assert!(copied_label(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn the_cluster_label_selects() {
        let labels = |value: &str| [("krishiv.ai/install".to_owned(), value.to_owned())].into();
        let mut settings = Settings::default();
        assert!(settings.selects(&BTreeMap::new()));
        let own = ClusterLabel::parse("krishiv.ai/install=a").unwrap();
        assert_eq!(own.to_string(), "krishiv.ai/install=a");
        settings.cluster_label = Some(own);
        assert!(settings.selects(&labels("a")));
        assert!(!settings.selects(&labels("b")));
        assert!(!settings.selects(&BTreeMap::new()));
        // Each would be another selector.
        for refused in ["a", "a=", "=b", "a=b,c=d", "a!=b", "a==b"] {
            assert!(ClusterLabel::parse(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn an_allowed_setting_prints_as_it_was_written() {
        for text in [
            "krishiv.auth.clientCa",
            "krishiv.auth.roles.*",
            "krishiv.auth.clientCertificates=optional",
        ] {
            assert_eq!(Allowed::parse(text).unwrap().to_string(), text);
        }
    }

    #[test]
    fn an_image_prefix_ends_where_a_part_of_the_reference_ends() {
        let any = Settings::default();
        assert!(any.allows_image("example.com/any:1"));
        let some = Settings {
            image_repository: "ghcr.io/krishivai/krishiv".to_owned(),
            image_prefixes: vec!["example.com/krishiv".to_owned(), "example.org/".to_owned()],
            ..Settings::default()
        };
        for image in [
            "ghcr.io/krishivai/krishiv:0.4.0",
            "example.com/krishiv",
            "example.com/krishiv:0.4.0",
            "example.com/krishiv@sha256:00",
            "example.com/krishiv/full:0.4.0",
            "example.org/any:1",
        ] {
            assert!(some.allows_image(image), "{image}");
        }
        for image in [
            "ghcr.io/krishivai/krishiv-other:0.4.0",
            "ghcr.io/krishivai/krishiv/other:0.4.0",
            "example.com/krishiv-other:0.4.0",
            "example.com.evil.test/krishiv",
            "docker.io/example.org/any",
        ] {
            assert!(!some.allows_image(image), "{image}");
        }
    }

    #[test]
    fn a_version_below_the_lowest_is_refused() {
        assert!(Settings::default().allows_version("nightly"));
        let settings = Settings {
            lowest_version: Some(Version::parse("0.4.10").unwrap()),
            ..Settings::default()
        };
        for version in ["0.4.10", "0.4.11", "0.4.11-rc.1", "0.10.0", "1.0.0"] {
            assert!(settings.allows_version(version), "{version}");
        }
        for version in [
            "0.4.9",
            "0.4.10-rc.1",
            "0.3.99",
            "nightly",
            "0.5",
            "0.5.0.1",
        ] {
            assert!(!settings.allows_version(version), "{version}");
        }
        for text in ["", "1.2", "1.2.x", "1.2.+3", "1.2.3-rc.1"] {
            assert!(Version::parse(text).is_err(), "{text}");
        }
    }

    #[test]
    fn a_bound_name_belongs_to_one_cluster() {
        assert!(Settings::default().allows_name("a", "anything"));
        let bound = Settings {
            bind_names: true,
            ..Settings::default()
        };
        assert!(bound.allows_name("a", "a-token"));
        assert!(bound.allows_name("a-b", "a-b-token"));
        for name in ["a", "a-", "ab-token", "token", "a-b-token"] {
            assert!(!bound.allows_name("a", name), "{name}");
        }
    }
}
