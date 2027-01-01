// SPDX-License-Identifier: Apache-2.0
//! Tests of the declarations, the providers, the resolver of a session and the start checks. The
//! file reads themselves are tested in `path/tests.rs`.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::{OptionValue, SecretString};
use krishiv_connector_sdk as sdk;
use krishiv_io::SecretResolver;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, PrincipalKind, Privilege,
    Securable,
};
use krishiv_plan::{LogicalPlan, PlanNode, ReadSource};

use super::canary::{Canary, LogCapture};
use super::decl::{ProviderDecl, parse};
use super::path::Layout;
use super::provider::{DirectoryProvider, EnvProvider};
use super::scopes::covers;
use super::{
    SecretProvider, SecretProviderFactory, SecretReadError, SecretScopes, SessionSecrets,
    check_server_secrets, is_secret_declaration_key, is_secrets_key,
};
use crate::auth::AuthConfig;
use crate::{EngineRuntime, ExplainMode, Session};

fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// The refusal of `declarations` parsed and built with `others`, as text.
fn refusal(declarations: &[(&str, &str)], others: &[(&str, &str)]) -> String {
    let e = SecretScopes::build(
        &pairs(declarations),
        &Config::new(),
        &pairs(others),
        &[Arc::new(Vault::default())],
    )
    .expect_err("refused");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidConfigValue,
        "{e}"
    );
    e.to_string()
}

/// A provider a host registers: one value per read counter, and failures on request.
#[derive(Debug, Default, Clone)]
struct Vault {
    values: Arc<Mutex<BTreeMap<String, String>>>,
    down: Arc<AtomicBool>,
    reads: Arc<AtomicUsize>,
}

const DOWN: &str = "vault.internal:8200 refused the lease of role etl";

impl Vault {
    fn with(key: &str, value: &str) -> Self {
        let v = Self::default();
        v.put(key, value);
        v
    }

    fn put(&self, key: &str, value: &str) {
        self.values
            .lock()
            .unwrap()
            .insert(key.to_owned(), value.to_owned());
    }
}

impl SecretProvider for Vault {
    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<SecretString, SecretReadError>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let r = if self.down.load(Ordering::SeqCst) {
            Err(SecretReadError::Unavailable(DOWN.to_owned()))
        } else {
            self.values
                .lock()
                .unwrap()
                .get(key)
                .map(SecretString::new)
                .ok_or(SecretReadError::NotFound)
        };
        Box::pin(std::future::ready(r))
    }
}

impl SecretProviderFactory for Vault {
    fn name(&self) -> &str {
        "vault"
    }

    fn build(
        &self,
        _scope: &str,
        options: &BTreeMap<String, String>,
    ) -> Result<Arc<dyn SecretProvider>, KrishivError> {
        if let Some(k) = options.keys().find(|k| *k != "role") {
            return Err(super::decl::refuse(k, "not a setting of vault"));
        }
        Ok(Arc::new(self.clone()))
    }
}

/// Allows everything but `USAGE` on secrets, which `open` decides.
#[derive(Debug)]
struct Gate {
    open: AtomicBool,
    asked: AtomicUsize,
}

impl Gate {
    fn new(open: bool) -> Arc<Self> {
        Arc::new(Self {
            open: AtomicBool::new(open),
            asked: AtomicUsize::new(0),
        })
    }
}

impl AccessPolicy for Gate {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let secret = matches!(securable, Securable::Secret { .. });
        if secret {
            assert_eq!(privilege, Privilege::Usage);
            self.asked.fetch_add(1, Ordering::SeqCst);
        }
        let d = if secret && !self.open.load(Ordering::SeqCst) {
            AccessDecision::Deny {
                reason: "not granted".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(d)))
    }
}

fn user(name: &str, tenant: Option<&str>) -> Principal {
    let mut p = Principal::new(name, PrincipalKind::User);
    p.tenant = tenant.map(str::to_owned);
    p
}

/// The session resolver of `declarations` over `vault`, behind `gate`.
fn resolver(declarations: &[(&str, &str)], vault: &Vault, gate: &Arc<Gate>) -> SessionSecrets {
    let scopes = SecretScopes::build(
        &pairs(declarations),
        &Config::new(),
        &[],
        &[Arc::new(vault.clone())],
    )
    .unwrap();
    SessionSecrets {
        scopes: Arc::new(scopes),
        policy: Arc::clone(gate) as Arc<dyn AccessPolicy>,
    }
}

fn resolve(
    r: &dyn SecretResolver,
    p: &Principal,
    scope: &str,
    key: &str,
) -> Result<String, KrishivError> {
    block_on(r.resolve(p, scope, key)).map(|s| s.expose_secret().to_owned())
}

const VAULT: (&str, &str) = ("krishiv.secrets.prod.provider", "vault");

// ---- declarations ----

#[test]
fn declaration_keys_are_told_from_the_registered_ones() {
    for k in [
        "krishiv.secrets.prod.provider",
        "krishiv.secrets.prod.root.x",
    ] {
        assert!(is_secret_declaration_key(k) && is_secrets_key(k), "{k}");
    }
    for k in [
        "krishiv.secrets.refreshInterval",
        "krishiv.secrets.maxStaleIntervals",
    ] {
        assert!(!is_secret_declaration_key(k) && is_secrets_key(k), "{k}");
    }
    assert!(!is_secrets_key("krishiv.io.maxInFlight"));
}

#[test]
fn a_bad_declaration_is_refused_without_its_value() {
    let env = ("krishiv.secrets.prod.provider", "env");
    let file = ("krishiv.secrets.prod.provider", "file");
    let kube = ("krishiv.secrets.prod.provider", "kubernetes");
    let cases: &[(&[(&str, &str)], &str)] = &[
        (
            &[("krishiv.secrets.a b.provider", "vault")],
            "only letters, digits",
        ),
        (&[("krishiv.secrets.prod.prefix", "canary9")], "provider"),
        (&[env], "prefix"),
        (
            &[env, ("krishiv.secrets.prod.prefix", "")],
            "whole environment",
        ),
        (
            &[env, ("krishiv.secrets.prod.prefix", "canary9=")],
            "prefix",
        ),
        (
            &[
                env,
                ("krishiv.secrets.prod.prefix", "P_"),
                ("krishiv.secrets.prod.path", "canary9"),
            ],
            "not a setting of the env provider",
        ),
        (&[file], "path"),
        (
            &[file, ("krishiv.secrets.prod.path", "canary9/x")],
            "absolute",
        ),
        (
            &[kube, ("krishiv.secrets.prod.path", "canary9")],
            "absolute",
        ),
        (&[VAULT, ("krishiv.secrets.prod.tenants", " , ")], "tenant"),
        (
            &[VAULT, ("krishiv.secrets.prod.minRole", "viewer")],
            "operator",
        ),
        (&[VAULT, ("krishiv.secrets.PROD.provider", "vault")], "case"),
        (&[("krishiv.secrets.prod.provider", "canary9")], "provider"),
    ];
    for (declared, reason) in cases {
        let text = refusal(declared, &[]);
        assert!(text.contains(reason), "{declared:?}: {text}");
        assert!(!text.contains("canary9"), "{declared:?}: {text}");
    }
}

#[test]
fn a_declaration_debug_names_plugin_options_only() {
    let scopes = parse(&pairs(&[
        VAULT,
        ("krishiv.secrets.prod.role", "canary9"),
        ("krishiv.secrets.prod.tenants", "acme, beta"),
        ("krishiv.secrets.prod.minRole", "operator"),
    ]))
    .unwrap();
    let prod = &scopes["prod"];
    assert!(matches!(prod.provider, ProviderDecl::Plugin { .. }));
    let text = format!("{prod:?}");
    assert!(text.contains("role") && !text.contains("canary9"), "{text}");
    assert!(prod.operators && prod.min_role_given);
    assert!(prod.visible_to(Some("acme")) && prod.visible_to(Some("beta")));
    assert!(!prod.visible_to(Some("other")) && !prod.visible_to(None));
}

#[test]
fn overlapping_scopes_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let env = refusal(
        &[
            ("krishiv.secrets.a.provider", "env"),
            ("krishiv.secrets.a.prefix", "APP_"),
            ("krishiv.secrets.b.provider", "env"),
            ("krishiv.secrets.b.prefix", "APP_DB_"),
        ],
        &[],
    );
    assert!(env.contains("the same values"), "{env}");
    let plugin = refusal(
        &[
            ("krishiv.secrets.a.provider", "vault"),
            ("krishiv.secrets.a.role", "r"),
            ("krishiv.secrets.b.provider", "vault"),
            ("krishiv.secrets.b.role", "r"),
        ],
        &[],
    );
    assert!(plugin.contains("the same values"), "{plugin}");
    #[cfg(unix)]
    {
        let link = dir.path().join("link");
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let linked = refusal(
            &[
                ("krishiv.secrets.a.provider", "file"),
                ("krishiv.secrets.a.path", &format!("{path}/real")),
                ("krishiv.secrets.b.provider", "file"),
                ("krishiv.secrets.b.path", &format!("{path}/link")),
            ],
            &[],
        );
        assert!(linked.contains("the same values"), "{linked}");
        // A link in the outer directory may lead into the inner one, whichever scope comes first.
        std::fs::create_dir(real.join("inner")).unwrap();
        for (a, b) in [("real", "real/inner"), ("link/inner", "real")] {
            let nested = refusal(
                &[
                    ("krishiv.secrets.a.provider", "file"),
                    ("krishiv.secrets.a.path", &format!("{path}/{a}")),
                    ("krishiv.secrets.b.provider", "file"),
                    ("krishiv.secrets.b.path", &format!("{path}/{b}")),
                ],
                &[],
            );
            assert!(nested.contains("the same values"), "{a} {b}: {nested}");
        }
        // Side by side is fine, a shared beginning of the name included.
        std::fs::create_dir(dir.path().join("real2")).unwrap();
        SecretScopes::build(
            &pairs(&[
                ("krishiv.secrets.a.provider", "file"),
                ("krishiv.secrets.a.path", &format!("{path}/real")),
                ("krishiv.secrets.b.provider", "file"),
                ("krishiv.secrets.b.path", &format!("{path}/real2")),
            ]),
            &Config::new(),
            &[],
            &[],
        )
        .unwrap();
        // The directory behind a kubelet mount's `..data` holds the mount's own values.
        let mount = dir.path().join("mount");
        std::fs::create_dir_all(mount.join("..v1")).unwrap();
        std::os::unix::fs::symlink("..v1", mount.join("..data")).unwrap();
        for behind in ["..data", "..v1"] {
            let mounted = refusal(
                &[
                    ("krishiv.secrets.a.provider", "kubernetes"),
                    ("krishiv.secrets.a.path", &format!("{path}/mount")),
                    ("krishiv.secrets.b.provider", "file"),
                    ("krishiv.secrets.b.path", &format!("{path}/mount/{behind}")),
                ],
                &[],
            );
            assert!(mounted.contains("the same values"), "{behind}: {mounted}");
        }
    }
}

/// A scope may not hand out the server's own credentials.
#[test]
fn a_scope_over_a_server_secret_is_refused() {
    let env = [
        ("krishiv.secrets.prod.provider", "env"),
        ("krishiv.secrets.prod.prefix", "APP_"),
    ];
    let text = refusal(&env, &[("krishiv.auth.tokens.a.secret", "env:APP_TOKEN")]);
    assert!(text.contains("krishiv.auth.tokens.a.secret"), "{text}");
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    std::fs::write(dir.path().join("tok"), "x").unwrap();
    let text = refusal(
        &[
            ("krishiv.secrets.prod.provider", "file"),
            ("krishiv.secrets.prod.path", root),
        ],
        &[("krishiv.auth.tokens.a.secret", &format!("file:{root}/tok"))],
    );
    assert!(text.contains("would give out the secret of"), "{text}");
    // The TLS files, in each form the listener takes.
    for key in [
        crate::auth::tls_config::CERT_KEY,
        crate::auth::tls_config::KEY_KEY,
    ] {
        for form in ["{}", "file:{}", " {} ", "file: {}"] {
            let text = refusal(
                &[
                    ("krishiv.secrets.prod.provider", "file"),
                    ("krishiv.secrets.prod.path", root),
                ],
                &[(key, &form.replace("{}", &format!("{root}/tok")))],
            );
            assert!(text.contains(key), "{form}: {text}");
        }
    }
    // Another prefix is fine.
    SecretScopes::build(
        &pairs(&env),
        &Config::new(),
        &pairs(&[("krishiv.auth.tokens.a.secret", "env:OTHER_TOKEN")]),
        &[],
    )
    .unwrap();
}

/// Statements read by path under the allowed roots, so no scope keeps its files there.
#[test]
fn a_scope_in_an_allowed_root_or_around_one_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    for made in ["data/keys", "apart/inner", "mount"] {
        std::fs::create_dir_all(dir.path().join(made)).unwrap();
    }
    let build = |provider: &str, path: &str, root: &str| {
        let declared = pairs(&[
            ("krishiv.secrets.prod.provider", provider),
            ("krishiv.secrets.prod.path", path),
        ]);
        let (config, _) = Config::from_pairs([("krishiv.io.local.allowedRoots", root)]).unwrap();
        let built = SecretScopes::build(&declared, &config, &[], &[]).map(|_| ());
        // The server's own check, before it listens, says the same.
        let dir = tempfile::tempdir().unwrap();
        let token = crate::auth::tests::secret_file(dir.path(), "tok", &"k".repeat(40), 0o600);
        let auth = AuthConfig::from_settings([
            ("krishiv.auth.tokens.a.secret", token.as_str()),
            ("krishiv.auth.tokens.a.principal", "ada"),
            ("krishiv.auth.tokens.a.role", "operator"),
        ])
        .unwrap();
        let checked = check_server_secrets(&declared, &config, &auth);
        assert_eq!(
            built.as_ref().map_err(ToString::to_string),
            checked.as_ref().map_err(ToString::to_string)
        );
        built.map_err(|e| e.to_string())
    };
    let refused = |provider: &str, path: &str, root: &str| {
        let text = build(provider, path, root).expect_err("refused");
        assert!(text.contains("krishiv.io.local.allowedRoots"), "{text}");
        assert!(!text.contains(path), "the text names the path: {text}");
    };
    refused("file", &at("data"), &at("data"));
    refused("file", &at("data/keys"), &at("data"));
    refused("file", &at("data/not-there-yet"), &at("data"));
    refused("file", &at("apart"), &at("apart/inner"));
    build("file", &at("apart"), &at("data")).unwrap();
    // A name that only begins like the root's is another directory.
    build("file", &at("data2"), &at("data")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(dir.path().join("data/keys"), dir.path().join("link")).unwrap();
        refused("file", &at("link"), &at("data"));
        symlink(dir.path().join("gone"), dir.path().join("dangling")).unwrap();
        refused("file", &at("dangling"), &at("data"));
        // The files of a kubelet mount are behind `..data`.
        build("kubernetes", &at("mount"), &at("data")).unwrap();
        symlink(
            dir.path().join("data/keys"),
            dir.path().join("mount/..data"),
        )
        .unwrap();
        refused("kubernetes", &at("mount"), &at("data"));
    }
}

/// Windows reads `app_token` for `APP_TOKEN`, so the start checks compare as it does.
#[test]
fn a_prefix_covers_names_of_any_case_where_the_system_does() {
    for (prefix, name) in [("APP_", "APP_TOKEN"), ("APP_", "APP_")] {
        assert!(covers(prefix, name, false) && covers(prefix, name, true));
    }
    assert!(!covers("APP_", "app_token", false));
    assert!(covers("APP_", "app_token", true));
    // Not only ASCII, and the two forms may differ in their length in bytes (U+2C65, U+023A).
    for (prefix, name) in [
        ("\u{c4}_", "\u{e4}_token"),
        ("\u{e4}_", "\u{c4}_TOKEN"),
        ("\u{2c65}_", "\u{23a}_TOKEN"),
    ] {
        assert!(!covers(prefix, name, false), "{prefix} {name}");
        assert!(covers(prefix, name, true), "{prefix} {name}");
    }
    for (prefix, name) in [("APP_", "APP"), ("APP_", "OTHER"), ("AB", "a\u{e9}")] {
        assert!(!covers(prefix, name, false) && !covers(prefix, name, true));
    }
}

#[test]
fn env_scopes_and_environment_substitution_exclude_each_other() {
    let (config, _) =
        Config::from_pairs([("krishiv.server.sql.substituteEnvironment", "true")]).unwrap();
    let e = SecretScopes::build(
        &pairs(&[
            ("krishiv.secrets.prod.provider", "env"),
            ("krishiv.secrets.prod.prefix", "APP_"),
        ]),
        &config,
        &[],
        &[],
    )
    .unwrap_err();
    assert!(e.to_string().contains("substituteEnvironment"), "{e}");
}

#[test]
fn the_refresh_settings_have_bounds() {
    for (key, bad) in [
        ("krishiv.secrets.refreshInterval", "5s"),
        ("krishiv.secrets.refreshInterval", "2h"),
        ("krishiv.secrets.maxStaleIntervals", "101"),
    ] {
        let built = Config::from_pairs([(key, bad)]).and_then(|(c, _)| {
            SecretScopes::build(&pairs(&[VAULT]), &c, &[], &[Arc::new(Vault::default())])
        });
        assert!(built.is_err(), "{key}={bad}");
    }
}

#[test]
fn a_registered_provider_may_not_take_a_built_in_name() {
    #[derive(Debug)]
    struct Env;
    impl SecretProviderFactory for Env {
        fn name(&self) -> &str {
            "env"
        }
        fn build(
            &self,
            _: &str,
            _: &BTreeMap<String, String>,
        ) -> Result<Arc<dyn SecretProvider>, KrishivError> {
            unreachable!("never asked")
        }
    }
    assert!(
        EngineRuntime::builder()
            .secret_provider(Arc::new(Env))
            .config("krishiv.secrets.prod.provider", "env",)
            .config("krishiv.secrets.prod.prefix", "APP_")
            .build()
            .is_err()
    );
}

// ---- providers ----

#[test]
fn the_env_provider_reads_only_its_prefix() {
    fn lookup(name: &str) -> Option<OsString> {
        match name {
            "APP_DB" => Some("pw".into()),
            "APP_BIG" => Some("x".repeat(16 * 1024 + 1).into()),
            "APP_MAX" => Some("x".repeat(16 * 1024).into()),
            #[cfg(unix)]
            "APP_RAW" => {
                use std::os::unix::ffi::OsStringExt;
                Some(OsString::from_vec(vec![0xff, 0xfe]))
            }
            _ => None,
        }
    }
    let p = EnvProvider::new("APP_".to_owned(), lookup);
    let read = |k: &str| block_on(p.read(k));
    assert_eq!(read("DB").unwrap().expose_secret(), "pw");
    assert_eq!(read("MAX").unwrap().expose_secret().len(), 16 * 1024);
    assert!(matches!(read("BIG"), Err(SecretReadError::Unavailable(_))));
    #[cfg(unix)]
    assert!(matches!(read("RAW"), Err(SecretReadError::Unavailable(_))));
    for unknown in ["NONE", "db", "D-B", ""] {
        assert!(
            matches!(read(unknown), Err(SecretReadError::NotFound)),
            "{unknown}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn the_directory_provider_sees_a_new_value() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let write = |v: &str| {
        let f = dir.path().join("db");
        std::fs::write(&f, v).unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
    };
    let p = DirectoryProvider::new(dir.path().to_owned(), Layout::File);
    write("one\n");
    assert_eq!(p.read("db").await.unwrap().expose_secret(), "one");
    write("two\n");
    assert_eq!(p.read("db").await.unwrap().expose_secret(), "two");
    assert!(matches!(
        p.read("other").await,
        Err(SecretReadError::NotFound)
    ));
}

// ---- the session's resolver ----

#[test]
fn the_grammar_comes_before_the_policy_and_the_policy_before_the_provider() {
    let vault = Vault::with("db", "pw");
    let gate = Gate::new(false);
    let r = resolver(&[VAULT], &vault, &gate);
    let ada = user("ada", None);
    for (scope, key) in [
        ("a b", "db"),
        ("prod", "../db"),
        ("prod", ".db"),
        ("", "db"),
    ] {
        let e = resolve(&r, &ada, scope, key).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivSecretNotFound, "{e}");
        assert_eq!(e.sql_state(), Some("42704"));
    }
    assert_eq!(gate.asked.load(Ordering::SeqCst), 0);
    // Without USAGE a declared, an undeclared scope and an unknown key are all 42501.
    for (scope, key) in [("prod", "db"), ("prod", "nope"), ("dev", "db")] {
        let e = resolve(&r, &ada, scope, key).unwrap_err();
        assert_eq!(e.sql_state(), Some("42501"), "{e}");
    }
    assert_eq!(vault.reads.load(Ordering::SeqCst), 0);
    gate.open.store(true, Ordering::SeqCst);
    assert_eq!(resolve(&r, &ada, "prod", "db").unwrap(), "pw");
    assert_eq!(vault.reads.load(Ordering::SeqCst), 1);
}

/// With `USAGE`, another tenant's scope reads exactly as one that does not exist.
#[test]
fn another_tenants_scope_reads_as_a_missing_one() {
    let vault = Vault::with("db", "pw");
    let gate = Gate::new(true);
    let r = resolver(
        &[VAULT, ("krishiv.secrets.prod.tenants", "acme")],
        &vault,
        &gate,
    );
    assert_eq!(
        resolve(&r, &user("ada", Some("acme")), "prod", "db").unwrap(),
        "pw"
    );
    for tenant in [None, Some("beta")] {
        let p = user("bob", tenant);
        let hidden = resolve(&r, &p, "prod", "db").unwrap_err();
        let missing = resolve(&r, &p, "prox", "db").unwrap_err();
        assert_eq!(hidden.error_class(), ErrorClass::KrishivSecretNotFound);
        assert_eq!(
            hidden.to_string().replace("prod", "S"),
            missing.to_string().replace("prox", "S")
        );
    }
    assert_eq!(vault.reads.load(Ordering::SeqCst), 1);
}

#[test]
fn a_provider_failure_reaches_the_log_and_not_the_caller() {
    let vault = Vault::with("db", "pw");
    vault.down.store(true, Ordering::SeqCst);
    let r = resolver(&[VAULT], &vault, &Gate::new(true));
    let log = LogCapture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(log.writer())
        .finish();
    let e = tracing::subscriber::with_default(subscriber, || {
        resolve(&r, &user("ada", None), "prod", "db").unwrap_err()
    });
    assert_eq!(e.error_class(), ErrorClass::KrishivSecretUnavailable);
    assert_eq!(e.sql_state(), Some("08000"));
    assert!(!e.to_string().contains("8200"), "{e}");
    let log = String::from_utf8(log.bytes()).unwrap();
    assert!(log.contains("8200"), "{log}");
}

fn runtime(vault: &Vault) -> Arc<EngineRuntime> {
    EngineRuntime::builder()
        .secret_provider(Arc::new(vault.clone()))
        .config(VAULT.0, VAULT.1)
        .config("krishiv.secrets.prod.role", "etl")
        .build()
        .unwrap()
}

/// Each query's I/O context reads the value anew: a rotated secret is used by the next query, and
/// one context keeps the value it has until its refresh.
#[test]
fn a_rotated_secret_is_read_by_the_next_query() {
    let vault = Vault::with("db", "one");
    let gate = Gate::new(true);
    let s = Session::builder()
        .runtime(runtime(&vault))
        .access_policy(Arc::clone(&gate) as Arc<dyn AccessPolicy>)
        .build()
        .unwrap();
    let me = Principal::local_user();
    let first = s.scoped_io();
    assert_eq!(resolve(first.secrets(), &me, "prod", "db").unwrap(), "one");
    vault.put("db", "two");
    assert_eq!(resolve(first.secrets(), &me, "prod", "db").unwrap(), "one");
    let next = s.scoped_io();
    assert_eq!(resolve(next.secrets(), &me, "prod", "db").unwrap(), "two");
    // A revoked USAGE stops the next query.
    gate.open.store(false, Ordering::SeqCst);
    let e = resolve(s.scoped_io().secrets(), &me, "prod", "db").unwrap_err();
    assert_eq!(e.sql_state(), Some("42501"));
}

/// A `REVOKE` in the middle of a long query: refused at the next refresh, with no stale value.
#[tokio::test(start_paused = true)]
async fn a_revoke_stops_a_running_query_at_its_next_refresh() {
    let vault = Vault::with("db", "one");
    let gate = Gate::new(true);
    let s = Session::builder()
        .runtime(runtime(&vault))
        .access_policy(Arc::clone(&gate) as Arc<dyn AccessPolicy>)
        .build()
        .unwrap();
    let me = Principal::local_user();
    let io = s.scoped_io();
    let read = async || io.secrets().resolve(&me, "prod", "db").await;
    assert_eq!(read().await.unwrap().expose_secret(), "one");
    gate.open.store(false, Ordering::SeqCst);
    assert_eq!(read().await.unwrap().expose_secret(), "one");
    tokio::time::advance(std::time::Duration::from_secs(301)).await;
    let e = read().await.unwrap_err();
    assert_eq!(e.sql_state(), Some("42501"), "{e}");
}

/// A connector whose read gives a row every half second and never ends.
struct Ticks;

#[derive(Debug)]
struct TicksTable;

impl sdk::Connector for Ticks {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "ticks".into()
    }
    fn version(&self) -> sdk::ConnectorVersion {
        sdk::ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a sdk::OpenRequest,
    ) -> sdk::BoxFuture<'a, Result<Arc<dyn sdk::Table>, sdk::ConnectorError>> {
        Box::pin(async move {
            assert!(req.options.secret("token").is_some());
            Ok(Arc::new(TicksTable) as Arc<dyn sdk::Table>)
        })
    }
}

impl sdk::Table for TicksTable {
    fn schema(&self) -> arrow_schema::SchemaRef {
        let id = arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false);
        Arc::new(arrow_schema::Schema::new(vec![id]))
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a sdk::ScanRequest,
        _: sdk::PlanContext,
    ) -> sdk::BoxFuture<'a, Result<sdk::ScanPlan, sdk::ConnectorError>> {
        let parts = vec![sdk::Partition::new(Vec::new())];
        Box::pin(async move { Ok(sdk::ScanPlan::new(parts, true)) })
    }
    fn read<'a>(
        &'a self,
        _: sdk::ReadTask<'a>,
        _: sdk::ReadContext,
    ) -> sdk::BoxFuture<
        'a,
        Result<
            sdk::BoxStream<'static, Result<arrow_array::RecordBatch, sdk::ConnectorError>>,
            sdk::ConnectorError,
        >,
    > {
        let schema = sdk::Table::schema(self);
        Box::pin(async move {
            let ticks = futures::stream::unfold(0_i64, move |i| {
                let schema = Arc::clone(&schema);
                async move {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    let ids = Arc::new(arrow_array::Int64Array::from(vec![i]));
                    let batch = arrow_array::RecordBatch::try_new(schema, vec![ids])
                        .map_err(|e| sdk::ConnectorError::io(e.to_string()));
                    Some((batch, i + 1))
                }
            });
            Ok(Box::pin(ticks) as sdk::BoxStream<'static, _>)
        })
    }
}

/// A query reading from a connector that was opened with a secret ends with 42501 after a `REVOKE`:
/// in real time, over the shortest refresh interval there is (10 s).
#[test]
fn a_revoke_stops_a_running_connector_read() {
    let gate = Gate::new(true);
    let s = Session::builder()
        .runtime(
            EngineRuntime::builder()
                .secret_provider(Arc::new(Vault::with("db", "one")))
                .config(VAULT.0, VAULT.1)
                .config("krishiv.secrets.refreshInterval", "10s")
                .build()
                .unwrap(),
        )
        .access_policy(Arc::clone(&gate) as Arc<dyn AccessPolicy>)
        .build()
        .unwrap();
    s.with_connector(Ticks).unwrap();
    s.conf()
        .set("krishiv.experimental.connectorSdk", "true")
        .unwrap();
    let df = s
        .read()
        .format("ticks")
        .option_secret("token", "prod", "db")
        .load(Vec::<String>::new());
    let revoke = std::thread::spawn({
        let gate = Arc::clone(&gate);
        move || {
            std::thread::sleep(std::time::Duration::from_secs(2));
            gate.open.store(false, Ordering::SeqCst);
        }
    });
    let started = std::time::Instant::now();
    // The read never ends by itself.
    let timed = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let counted = timed.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(60), df.count()).await
    });
    let e = counted
        .expect("the revoked read still runs after six refresh intervals")
        .unwrap_err();
    revoke.join().unwrap();
    assert_eq!(e.sql_state(), Some("42501"), "{e}");
    assert!(
        started.elapsed() >= std::time::Duration::from_secs(5),
        "the open was refused, not the running read"
    );
}

/// The keys are static in every session of a built runtime, the embedded engine's included.
#[test]
fn no_session_changes_or_lists_a_secret_setting() {
    let rt = runtime(&Vault::with("db", "pw"));
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    for key in [
        "krishiv.secrets.prod.provider",
        "krishiv.secrets.new.provider",
        "krishiv.secrets.refreshInterval",
    ] {
        for sql in [format!("SET {key} = 60s"), format!("RESET {key}")] {
            let e = block_on(s.sql(&sql)).map(|_| ()).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::CannotModifyStaticConfig,
                "{sql}: {e}"
            );
        }
        let e = s.conf().set(key, "60s").map(|_| ()).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::CannotModifyStaticConfig, "{e}");
        assert!(
            Session::builder()
                .runtime(Arc::clone(&rt))
                .config(key, "60s")
                .build()
                .is_err(),
            "{key} on a session builder"
        );
    }
    let listed = block_on(async { s.sql("SET -v").await?.collect().await }).unwrap();
    assert!(!format!("{listed:?}").contains("krishiv.secrets.prod"));
}

// ---- the server's start ----

#[test]
fn a_server_with_scopes_needs_authentication_and_the_roles_provider() {
    let dir = tempfile::tempdir().unwrap();
    let token = crate::auth::tests::secret_file(dir.path(), "tok", &"k".repeat(40), 0o600);
    let auth = AuthConfig::from_settings([
        ("krishiv.auth.tokens.a.secret", token.as_str()),
        ("krishiv.auth.tokens.a.principal", "ada"),
        ("krishiv.auth.tokens.a.role", "operator"),
    ])
    .unwrap();
    let open = AuthConfig::from_settings([]).unwrap();
    let config = Config::new();
    let declared = pairs(&[VAULT, ("krishiv.secrets.prod.minRole", "operator")]);

    check_server_secrets(&[], &config, &open).unwrap();
    let e = check_server_secrets(&declared, &config, &open).unwrap_err();
    assert!(e.to_string().contains("needs authentication"), "{e}");
    check_server_secrets(&declared, &config, &auth).unwrap();

    let (grants, _) = Config::from_pairs([("krishiv.access.provider", "grants")]).unwrap();
    let e = check_server_secrets(&declared, &grants, &auth).unwrap_err();
    assert!(e.to_string().contains("grant USAGE"), "{e}");
    check_server_secrets(&pairs(&[VAULT]), &grants, &auth).unwrap();
}

// ---- the canary ----

/// A plan with a secret in its read options, run through every surface that shows a plan, a
/// setting, an error, a log line or a stored query: none holds the value.
#[test]
fn no_surface_shows_the_value() {
    let canary = Canary::new("session");
    let vault = Vault::with("db", canary.value());
    let history = tempfile::tempdir().unwrap();
    let data = tempfile::tempdir().unwrap();
    let log = LogCapture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(log.writer())
        .finish();
    let mut surfaces: Vec<(String, String)> = Vec::new();
    // The reads and writes below wait on Tokio timers: a runtime with a worker of its own.
    let timers = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let _timers = timers.enter();
    tracing::subscriber::with_default(subscriber, || {
        let rt = EngineRuntime::builder()
            .secret_provider(Arc::new(vault.clone()))
            .config(VAULT.0, VAULT.1)
            .config("krishiv.history.path", history.path().to_str().unwrap())
            .build()
            .unwrap();
        let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
        let path = data.path().join("t");
        let written = block_on(async {
            s.range(0, 5, 1, None)
                .write()
                .parquet(path.to_str().unwrap())
                .await
        });
        written.unwrap();
        // The session holds the value from here on.
        let io = s.scoped_io();
        let me = Principal::local_user();
        assert_eq!(
            resolve(io.secrets(), &me, "prod", "db").unwrap(),
            canary.value()
        );
        surfaces.push(("io debug".to_owned(), format!("{io:?}")));
        surfaces.push((
            "error".to_owned(),
            resolve(io.secrets(), &me, "prod", "nope")
                .unwrap_err()
                .to_string(),
        ));

        let read = LogicalPlan::new(PlanNode::Read(ReadSource::files(
            "parquet",
            vec![OptionValue::from_user("path", path.to_str().unwrap())],
            [("token".to_owned(), OptionValue::reference("prod", "db"))]
                .into_iter()
                .collect(),
        )));
        let df = crate::DataFrame::new(s.clone(), Arc::new(read));
        // What a driver sends to a worker names the secret.
        let analysis = block_on(df.analysis()).unwrap();
        let (_, physical) = block_on(s.physical(&analysis.analyzed, &analysis.env)).unwrap();
        let bytes = krishiv_plan_codec::encode(&physical).unwrap();
        canary.assert_absent("plan bytes", &bytes);
        for mode in [
            ExplainMode::Simple,
            ExplainMode::Extended,
            ExplainMode::Formatted,
            ExplainMode::Cost,
            ExplainMode::Codegen,
        ] {
            surfaces.push((
                format!("explain {mode:?}"),
                format!("{:?}", block_on(df.explain(mode))),
            ));
        }
        let shown = block_on(df.explain(ExplainMode::Extended)).unwrap();
        assert!(shown.contains("token"), "EXPLAIN shows the option: {shown}");
        surfaces.push(("rows".to_owned(), format!("{:?}", block_on(df.collect()))));
        let tables = block_on(async { s.sql("SHOW TABLES IN system").await?.collect().await });
        surfaces.push(("system".to_owned(), format!("{tables:?}")));
        for table in [
            "queries",
            "sessions",
            "metrics",
            "memory",
            "catalogs",
            "capabilities",
        ] {
            let rows = block_on(async {
                s.sql(&format!("SELECT * FROM system.{table}"))
                    .await?
                    .collect()
                    .await
            })
            .unwrap();
            surfaces.push((format!("system.{table}"), format!("{rows:?}")));
        }
        rt.profile_history.as_ref().unwrap().flush();
    });
    let stored = crate::profile_history::read_history(history.path()).unwrap();
    assert!(!stored.is_empty(), "no query was stored");
    for q in &stored {
        surfaces.push(("history text".to_owned(), format!("{:?}", q.sql)));
        surfaces.push(("history profile".to_owned(), q.profile.clone()));
    }
    for (name, text) in &surfaces {
        canary.assert_absent(name, text);
    }
    let log = log.bytes();
    assert!(!log.is_empty());
    canary.assert_absent("log", &log);
}

#[cfg(feature = "unstable-ir")]
#[test]
fn an_env_scope_variable_is_not_substituted() {
    let runtime = crate::EngineRuntime::builder()
        .config("krishiv.secrets.path.provider", "env")
        .config("krishiv.secrets.path.prefix", "PATH")
        .build()
        .unwrap();
    let session = crate::Session::builder().runtime(runtime).build().unwrap();
    // The session has no grant on the scope; `PATH` is set in every test environment.
    for text in ["${env:PATH}", "${system:PATH}"] {
        assert_eq!(session.substitute_variables(text).unwrap(), text);
    }
    assert_ne!(
        session.substitute_variables("${env:HOME}").unwrap(),
        "${env:HOME}"
    );
}
