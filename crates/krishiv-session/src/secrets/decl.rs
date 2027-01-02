// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.secrets.<scope>.*` declarations: which settings they are, and what they say.
//! Everything is checked when the runtime is built, and any doubt is a refusal: an unknown setting
//! may be a misspelled restriction.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;

use krishiv_common::config::lookup;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::is_valid_scope;

use super::path::Layout;
use crate::auth::secret_ref::invalid;
use crate::catalog_decl::strip_prefix_ci;

/// The prefix of every secrets setting.
pub(crate) const SECRETS_PREFIX: &str = "krishiv.secrets.";

/// Whether `key` is a secrets setting, a scope's or a registered one, the prefix in any letter
/// case. All of them are fixed when the runtime is built.
pub(crate) fn is_secrets_key(key: &str) -> bool {
    strip_prefix_ci(key, SECRETS_PREFIX).is_some()
}

/// Whether `key` declares part of a secret scope: under `krishiv.secrets.` (the prefix in any
/// letter case) and not a registered setting such as `krishiv.secrets.refreshInterval`. Such a
/// key is given to [`crate::EngineRuntimeBuilder::config`]; the configuration registry does not
/// know it.
#[must_use]
pub fn is_secret_declaration_key(key: &str) -> bool {
    is_secrets_key(key) && lookup(key).is_none()
}

/// Where a scope's values come from.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum ProviderDecl {
    /// The variables whose names start with `prefix`.
    Env { prefix: String },
    /// One file per key under `root`.
    Directory { layout: Layout, root: PathBuf },
    /// A provider the host registered, with the settings it alone understands.
    Plugin {
        name: String,
        options: BTreeMap<String, String>,
    },
}

impl fmt::Debug for ProviderDecl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env { prefix } => f.debug_struct("Env").field("prefix", prefix).finish(),
            Self::Directory { layout, root } => f
                .debug_struct("Directory")
                .field("layout", layout)
                .field("root", root)
                .finish(),
            // Names only: a host's option may hold a credential.
            Self::Plugin { name, options } => f
                .debug_struct("Plugin")
                .field("name", name)
                .field("options", &options.keys().collect::<Vec<_>>())
                .finish(),
        }
    }
}

/// One declared scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScopeDecl {
    pub(crate) provider: ProviderDecl,
    /// The tenants whose principals see the scope; `None` is every principal.
    pub(crate) tenants: Option<BTreeSet<String>>,
    /// Whether the operator role holds `USAGE` (`minRole = operator`); else only admin does.
    pub(crate) operators: bool,
    /// Whether `minRole` was given: it means nothing under another access provider.
    pub(crate) min_role_given: bool,
}

impl ScopeDecl {
    /// Whether a principal of `tenant` sees the scope, as a catalog's `tenants` decides it.
    pub(crate) fn visible_to(&self, tenant: Option<&str>) -> bool {
        match (&self.tenants, tenant) {
            (None, _) => true,
            (Some(list), Some(t)) => list.contains(t),
            (Some(_), None) => false,
        }
    }
}

/// A setting as it was given, for the refusal that names it.
struct Given<'a> {
    key: &'a str,
    value: &'a str,
}

/// The scopes declared among `pairs`; other settings are ignored, and the last value of a key
/// wins, as in the configuration.
pub(crate) fn parse(
    pairs: &[(String, String)],
) -> Result<BTreeMap<String, ScopeDecl>, KrishivError> {
    let mut scopes: BTreeMap<&str, BTreeMap<&str, Given<'_>>> = BTreeMap::new();
    for (key, value) in pairs {
        if !is_secret_declaration_key(key) {
            continue;
        }
        let rest = strip_prefix_ci(key, SECRETS_PREFIX).unwrap_or_default();
        let Some((scope, setting)) = rest.split_once('.') else {
            return Err(refuse(
                key,
                "not a secrets setting; a scope is declared with krishiv.secrets.<scope>.provider",
            ));
        };
        if !is_valid_scope(scope) {
            return Err(refuse(
                key,
                "a scope name has only letters, digits, '_' and '-'",
            ));
        }
        scopes
            .entry(scope)
            .or_default()
            .insert(setting, Given { key, value });
    }
    let mut folded: BTreeMap<String, &str> = BTreeMap::new();
    for scope in scopes.keys() {
        if let Some(other) = folded.insert(scope.to_ascii_lowercase(), scope) {
            return Err(refuse(
                &provider_key(scope),
                &format!("the scopes '{other}' and '{scope}' differ only in letter case"),
            ));
        }
    }
    scopes
        .into_iter()
        .map(|(scope, settings)| Ok((scope.to_owned(), scope_decl(scope, settings)?)))
        .collect()
}

/// `krishiv.secrets.<scope>.provider`, the key a refusal about a whole scope names.
pub(crate) fn provider_key(scope: &str) -> String {
    format!("{SECRETS_PREFIX}{scope}.provider")
}

/// A startup refusal that names the key and never its value: an operator who puts the secret
/// itself into a declaration must not find it in the log.
pub(crate) fn refuse(key: &str, reason: &str) -> KrishivError {
    invalid(key, "...", reason)
}

fn scope_decl(
    scope: &str,
    mut settings: BTreeMap<&str, Given<'_>>,
) -> Result<ScopeDecl, KrishivError> {
    let Some(provider) = settings.remove("provider") else {
        return Err(refuse(
            &provider_key(scope),
            &format!(
                "the scope '{scope}' has no provider: env, file, kubernetes, or a registered one"
            ),
        ));
    };
    let tenants = match settings.remove("tenants") {
        None => None,
        Some(given) => {
            let list: BTreeSet<String> = given
                .value
                .split(',')
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(str::to_owned)
                .collect();
            // A blank value must not be the widest setting.
            if list.is_empty() {
                return Err(refuse(
                    given.key,
                    "an empty tenant list; remove the key for every tenant",
                ));
            }
            Some(list)
        }
    };
    let min_role = settings.remove("minRole");
    let operators = match &min_role {
        None => false,
        Some(given) => match given.value {
            "admin" => false,
            "operator" => true,
            _ => return Err(refuse(given.key, "admin or operator")),
        },
    };
    let decl = match provider.value {
        "env" => {
            let prefix = settings.remove("prefix").ok_or_else(|| {
                refuse(
                    provider.key,
                    &format!("the env provider needs {SECRETS_PREFIX}{scope}.prefix"),
                )
            })?;
            if prefix.value.is_empty() {
                return Err(refuse(
                    prefix.key,
                    "an empty prefix would give the scope the whole environment",
                ));
            }
            if prefix.value.contains(['=', '\0']) {
                return Err(refuse(prefix.key, "not the start of a variable name"));
            }
            ProviderDecl::Env {
                prefix: prefix.value.to_owned(),
            }
        }
        name @ ("file" | "kubernetes") => {
            let path = settings.remove("path").ok_or_else(|| {
                refuse(
                    provider.key,
                    &format!("the {name} provider needs {SECRETS_PREFIX}{scope}.path"),
                )
            })?;
            let root = PathBuf::from(path.value);
            if !root.is_absolute() {
                return Err(refuse(path.key, "the path must be absolute"));
            }
            ProviderDecl::Directory {
                layout: if name == "file" {
                    Layout::File
                } else {
                    Layout::Kubernetes
                },
                root,
            }
        }
        name => ProviderDecl::Plugin {
            name: name.to_owned(),
            options: std::mem::take(&mut settings)
                .into_iter()
                .map(|(k, given)| (k.to_owned(), given.value.to_owned()))
                .collect(),
        },
    };
    if let Some(given) = settings.values().next() {
        return Err(refuse(
            given.key,
            &format!("not a setting of the {} provider", provider.value),
        ));
    }
    Ok(ScopeDecl {
        provider: decl,
        tenants,
        operators,
        min_role_given: min_role.is_some(),
    })
}
