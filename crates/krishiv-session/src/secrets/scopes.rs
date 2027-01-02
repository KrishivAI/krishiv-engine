// SPDX-License-Identifier: Apache-2.0
//! The declared scopes of a runtime: built once, with every overlap refused, then shared by all
//! sessions. [`SessionSecrets`] is what one session's I/O context holds.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::config::{
    Config, ConfigValue, IO_LOCAL_ALLOWED_ROOTS, SECRETS_MAX_STALE_INTERVALS,
    SECRETS_REFRESH_INTERVAL, SERVER_SQL_SUBSTITUTE_ENVIRONMENT,
};
use krishiv_common::error::{KrishivError, KrishivSecretNotFound, KrishivSecretUnavailable};
use krishiv_common::principal::Principal;
use krishiv_common::secret::{SecretString, is_valid_scope};
use krishiv_io::{SecretRefresh, SecretResolver};
use krishiv_plan::analyzer::{AccessPolicy, Privilege, Securable, authorize};

use super::decl::{self, ProviderDecl, ScopeDecl, provider_key, refuse};
use super::path::{Layout, valid_key};
use super::provider::{
    DirectoryProvider, EnvProvider, SecretProvider, SecretProviderFactory, SecretReadError,
};
use crate::access::{allowed_roots, overlap, resolve_links};

/// The variable the Spark Connect token is read from when no setting names one.
const CONNECT_TOKEN_VARIABLE: &str = "SPARK_CONNECT_AUTHENTICATE_TOKEN";

/// The names of the built-in providers, which no registered one may take.
const BUILT_IN: [&str; 3] = ["env", "file", "kubernetes"];

#[derive(Debug)]
struct Scope {
    decl: ScopeDecl,
    provider: Arc<dyn SecretProvider>,
}

/// The scopes of one runtime.
#[derive(Debug)]
pub(crate) struct SecretScopes {
    scopes: BTreeMap<String, Scope>,
    refresh: SecretRefresh,
    operator_scopes: Arc<BTreeSet<String>>,
}

impl SecretScopes {
    /// Parses and checks the declarations among `declarations`. `others` are the remaining
    /// settings of the runtime and its catalogs, which may name a variable or a file of their own.
    pub(crate) fn build(
        declarations: &[(String, String)],
        config: &Config,
        others: &[(String, String)],
        factories: &[Arc<dyn SecretProviderFactory>],
    ) -> Result<Self, KrishivError> {
        let refresh = refresh(config)?;
        let decls = decl::parse(declarations)?;
        check_between(&decls)?;
        check_against(&decls, others)?;
        check_apart_from_data(&decls, config)?;
        let substitutes = config
            .get(&SERVER_SQL_SUBSTITUTE_ENVIRONMENT)
            .and_then(ConfigValue::as_bool)
            .unwrap_or(false);
        let mut scopes = BTreeMap::new();
        for (name, decl) in decls {
            if substitutes && matches!(decl.provider, ProviderDecl::Env { .. }) {
                return Err(refuse(
                    &provider_key(&name),
                    &format!(
                        "an env scope cannot be declared while {} is true: a statement could read \
                         its variables as text",
                        SERVER_SQL_SUBSTITUTE_ENVIRONMENT.key
                    ),
                ));
            }
            let provider = provider(&name, &decl.provider, factories)?;
            scopes.insert(name, Scope { decl, provider });
        }
        let operator_scopes = scopes
            .iter()
            .filter(|(_, s)| s.decl.operators)
            .map(|(name, _)| name.clone())
            .collect();
        Ok(Self {
            scopes,
            refresh,
            operator_scopes: Arc::new(operator_scopes),
        })
    }

    /// Whether no scope is declared: `secret()` then fails as it always did.
    pub(crate) fn is_empty(&self) -> bool {
        self.scopes.is_empty()
    }

    /// Whether an `env` scope holds the variable `name`, which only `secret()` may then read:
    /// its `USAGE` grant would otherwise be bypassed by `${env:..}` in a library session. The
    /// case is ignored, as Windows does for variable names.
    pub(crate) fn holds_variable(&self, name: &str) -> bool {
        self.scopes.values().any(|s| match &s.decl.provider {
            ProviderDecl::Env { prefix } => covers(prefix, name, true),
            _ => false,
        })
    }

    pub(crate) fn refresh(&self) -> SecretRefresh {
        self.refresh
    }

    /// The scopes whose `USAGE` the operator role holds (`minRole = operator`).
    pub(crate) fn operator_scopes(&self) -> &Arc<BTreeSet<String>> {
        &self.operator_scopes
    }

    /// The value of `key`. An undeclared scope, one of another tenant and an unknown key are one
    /// error with one text. A provider's reason goes to the log only.
    async fn read(
        &self,
        principal: &Principal,
        scope: &str,
        key: &str,
    ) -> Result<SecretString, KrishivError> {
        let Some(found) = self
            .scopes
            .get(scope)
            .filter(|s| s.decl.visible_to(principal.tenant.as_deref()))
        else {
            return Err(not_found(scope, key));
        };
        match found.provider.read(key).await {
            Ok(value) => Ok(value),
            Err(SecretReadError::NotFound) => Err(not_found(scope, key)),
            Err(SecretReadError::Unavailable(reason)) => {
                let provider = found.decl.provider.name();
                tracing::warn!(
                    target: "krishiv::secrets",
                    scope,
                    provider,
                    reason,
                    "a secret could not be read"
                );
                Err(KrishivSecretUnavailable {
                    scope: scope.to_owned(),
                    provider: provider.to_owned(),
                }
                .into())
            }
        }
    }
}

impl ProviderDecl {
    /// The provider's name as declared.
    fn name(&self) -> &str {
        match self {
            Self::Env { .. } => "env",
            Self::Directory {
                layout: Layout::File,
                ..
            } => "file",
            Self::Directory { .. } => "kubernetes",
            Self::Plugin { name, .. } => name,
        }
    }
}

fn not_found(scope: &str, key: &str) -> KrishivError {
    KrishivSecretNotFound {
        scope: scope.to_owned(),
        key: key.to_owned(),
    }
    .into()
}

fn provider(
    scope: &str,
    decl: &ProviderDecl,
    factories: &[Arc<dyn SecretProviderFactory>],
) -> Result<Arc<dyn SecretProvider>, KrishivError> {
    if let Some(taken) = factories.iter().find(|f| BUILT_IN.contains(&f.name())) {
        return Err(refuse(
            &provider_key(scope),
            &format!(
                "a registered provider has the built-in name '{}'",
                taken.name()
            ),
        ));
    }
    match decl {
        ProviderDecl::Env { prefix } => Ok(Arc::new(EnvProvider::new(prefix.clone(), |name| {
            std::env::var_os(name)
        }))),
        ProviderDecl::Directory { layout, root } => {
            Ok(Arc::new(DirectoryProvider::new(root.clone(), *layout)))
        }
        // The last one registered under a name wins, as for catalog factories.
        ProviderDecl::Plugin { name, options } => factories
            .iter()
            .rev()
            .find(|f| f.name() == name)
            .ok_or_else(|| {
                refuse(
                    &provider_key(scope),
                    "an unknown provider: env, file, kubernetes, or one this build registers",
                )
            })?
            .build(scope, options),
    }
}

/// The two registered settings, within the ranges the design allows.
fn refresh(config: &Config) -> Result<SecretRefresh, KrishivError> {
    let interval = config
        .get(&SECRETS_REFRESH_INTERVAL)
        .and_then(ConfigValue::as_duration)
        .unwrap_or(Duration::from_secs(300));
    if !(Duration::from_secs(10)..=Duration::from_secs(3600)).contains(&interval) {
        return Err(refuse(
            SECRETS_REFRESH_INTERVAL.key,
            "between 10 seconds and 1 hour",
        ));
    }
    let max_stale = config
        .get(&SECRETS_MAX_STALE_INTERVALS)
        .and_then(ConfigValue::as_int)
        .unwrap_or(3);
    let max_stale = u32::try_from(max_stale)
        .ok()
        .filter(|n| *n <= 100)
        .ok_or_else(|| refuse(SECRETS_MAX_STALE_INTERVALS.key, "between 0 and 100"))?;
    Ok(SecretRefresh {
        interval,
        max_stale,
    })
}

/// Whether an `env` scope with `prefix` reads the variable `name`, or every variable of the prefix
/// `name`. Windows takes variable names of any case as one (`any_case`), not only in ASCII.
pub(super) fn covers(prefix: &str, name: &str, any_case: bool) -> bool {
    if !any_case {
        return name.starts_with(prefix);
    }
    let mut name = name.chars().map(any_case_char);
    prefix
        .chars()
        .all(|c| name.next() == Some(any_case_char(c)))
}

/// One form for every letter case of `c`. Windows has its own table of single characters; going to
/// upper and then to lower case joins at least those pairs, and a pair too many only refuses more.
fn any_case_char(c: char) -> char {
    fn one(mut mapped: impl Iterator<Item = char>, c: char) -> char {
        match (mapped.next(), mapped.next()) {
            (Some(m), None) => m,
            _ => c,
        }
    }
    let upper = one(c.to_uppercase(), c);
    one(upper.to_lowercase(), upper)
}

/// Two scopes that would read the same values: `USAGE` on one would be `USAGE` on the other.
fn check_between(decls: &BTreeMap<String, ScopeDecl>) -> Result<(), KrishivError> {
    let mut seen: Vec<(&String, &ProviderDecl)> = Vec::new();
    for (name, decl) in decls {
        for (other, theirs) in &seen {
            let overlap = match (&decl.provider, *theirs) {
                (ProviderDecl::Env { prefix: a }, ProviderDecl::Env { prefix: b }) => {
                    covers(a, b, cfg!(windows)) || covers(b, a, cfg!(windows))
                }
                (
                    ProviderDecl::Directory { root: a, layout: x },
                    ProviderDecl::Directory { root: b, layout: y },
                ) => {
                    let theirs = read_from(b, *y);
                    // One inside the other counts too: a link in the outer one may lead into the
                    // inner one.
                    read_from(a, *x)
                        .iter()
                        .any(|dir| theirs.iter().any(|their| overlap(dir, their)))
                }
                (
                    ProviderDecl::Plugin {
                        name: a,
                        options: x,
                    },
                    ProviderDecl::Plugin {
                        name: b,
                        options: y,
                    },
                ) => a == b && x == y,
                _ => false,
            };
            if overlap {
                return Err(refuse(
                    &provider_key(name),
                    &format!("the scopes '{other}' and '{name}' would read the same values"),
                ));
            }
        }
        seen.push((name, &decl.provider));
    }
    Ok(())
}

/// The resolved directories a scope reads: its own and, for a kubelet mount, the one behind
/// `..data`, where the files are and which another scope may name directly.
fn read_from(root: &Path, layout: Layout) -> Vec<PathBuf> {
    let mut dirs = vec![resolved(root)];
    if layout == Layout::Kubernetes {
        dirs.push(resolved(&root.join("..data")));
    }
    dirs
}

/// A scope that would read a secret another setting names: the server's own tokens and keys, or
/// a catalog's credential.
pub(super) fn check_against(
    decls: &BTreeMap<String, ScopeDecl>,
    others: &[(String, String)],
) -> Result<(), KrishivError> {
    if decls.is_empty() {
        return Ok(());
    }
    let mut variables = vec![(CONNECT_TOKEN_VARIABLE, CONNECT_TOKEN_VARIABLE)];
    let mut files: Vec<(&str, PathBuf)> = Vec::new();
    for (key, value) in others {
        // A value may be a list, so every part of it is looked at.
        for part in value.split([',', ';']).chain([value.as_str()]) {
            let part = part.trim();
            if let Some(name) = part.strip_prefix("env:") {
                variables.push((key, name));
            } else if let Some(path) = part.strip_prefix("file:") {
                files.push((key, path.into()));
            }
        }
        if [
            crate::auth::tls_config::CERT_KEY,
            crate::auth::tls_config::KEY_KEY,
        ]
        .contains(&key.as_str())
        {
            files.push((key, crate::auth::tls_config::path_text(value).into()));
        }
    }
    for (name, decl) in decls {
        let taken = match &decl.provider {
            ProviderDecl::Env { prefix } => variables
                .iter()
                .find(|(_, variable)| covers(prefix, variable, cfg!(windows)))
                .map(|(key, _)| *key),
            ProviderDecl::Directory { root, .. } => {
                let real = resolved(root);
                files
                    .iter()
                    .find(|(_, file)| {
                        file.starts_with(root)
                            || file.starts_with(&real)
                            || resolved(file).starts_with(&real)
                    })
                    .map(|(key, _)| *key)
            }
            ProviderDecl::Plugin { .. } => None,
        };
        if let Some(key) = taken {
            return Err(refuse(
                &provider_key(name),
                &format!("the scope '{name}' would give out the secret of {key}"),
            ));
        }
    }
    Ok(())
}

/// A scope whose files a statement could read, list or replace by path: its directory and those of
/// `krishiv.io.local.allowedRoots` must lie apart, or `USAGE` on the scope would not be needed.
pub(super) fn check_apart_from_data(
    decls: &BTreeMap<String, ScopeDecl>,
    config: &Config,
) -> Result<(), KrishivError> {
    if !decls
        .values()
        .any(|d| matches!(d.provider, ProviderDecl::Directory { .. }))
    {
        return Ok(());
    }
    let roots = allowed_roots(config)?;
    if roots.is_empty() {
        return Ok(());
    }
    for (name, decl) in decls {
        let ProviderDecl::Directory { root, layout } = &decl.provider else {
            continue;
        };
        for dir in read_from(root, *layout) {
            // A link that leads nowhere yet could lead into a root later.
            let apart = resolve_links(&dir)
                .is_some_and(|dir| !roots.iter().any(|root| overlap(&dir, root)));
            if !apart {
                return Err(refuse(
                    &provider_key(name),
                    &format!(
                        "the directory of the scope '{name}' must lie apart from every directory \
                         of {}: a statement could read its files by path",
                        IO_LOCAL_ALLOWED_ROOTS.key
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// `path` with its links resolved. When it does not exist yet, the part that does is resolved and
/// the rest is appended.
fn resolved(path: &Path) -> PathBuf {
    let mut rest = Vec::new();
    let mut head = path;
    loop {
        if let Ok(real) = head.canonicalize() {
            return rest.iter().rev().fold(real, |p, name| p.join(name));
        }
        match (head.parent(), head.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name);
                head = parent;
            }
            _ => return path.to_owned(),
        }
    }
}

/// The resolver of one session: the runtime's scopes behind the session's access policy.
pub(crate) struct SessionSecrets {
    pub(crate) scopes: Arc<SecretScopes>,
    pub(crate) policy: Arc<dyn AccessPolicy>,
}

impl std::fmt::Debug for SessionSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionSecrets")
            .field("scopes", &self.scopes)
            .finish_non_exhaustive()
    }
}

impl SecretResolver for SessionSecrets {
    /// Grammar, then `USAGE`, then the provider. The policy is asked at every call, so a plan
    /// that was decoded and never analyzed here is checked too, and a `REVOKE` takes effect at
    /// the next refresh of a running query.
    fn resolve<'a>(
        &'a self,
        principal: &'a Principal,
        scope: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, krishiv_io::Result<SecretString>> {
        Box::pin(async move {
            if !is_valid_scope(scope) || !valid_key(key) {
                return Err(not_found(scope, key));
            }
            let securable = Securable::Secret {
                scope: scope.to_owned(),
            };
            authorize(&*self.policy, principal, &securable, Privilege::Usage).await?;
            self.scopes.read(principal, scope, key).await
        })
    }
}
