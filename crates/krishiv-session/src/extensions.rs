// SPDX-License-Identifier: Apache-2.0
//! `[FORCE] INSTALL name FROM '<file>' | '<https URL>'`, `LOAD [EXTENSION] name | '<file>'` and `SHOW EXTENSIONS` (ADR 0064).
//!
//! `INSTALL` reads a package and its signature bundle (the same path or URL with `.sigstore.json` added), checks both against the
//! runtime's `krishiv.extensions.*` settings and stores the package. A download goes through the store clients,
//! so the runtime's egress policy holds for it and for every redirect. `LOAD` repeats
//! every check with the settings of now, reads the signatures of the functions, and then stops with
//! `KRISHIV_UNSUPPORTED_FEATURE`: this build has no WebAssembly host. Nothing of a package runs here.

use std::collections::BTreeMap;
use std::path::PathBuf;

use krishiv_common::error::KrishivError;
use krishiv_exec::files::LocatedPath;
use krishiv_ext_package::{
    ExtensionError, Function, MAX_BUNDLE_BYTES, Refusal, Request, check, read_files,
};
use krishiv_io::ObjectUpTo;
use krishiv_plan::analyzer::Privilege;
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{ExtensionSource, InstallExtension, LoadExtension, LoadTarget};

use crate::analyze::command_schema::CommandColumn;
use crate::command::data_type;
use crate::session::{QueryEnv, internal, unsupported_statement};
use crate::{DataFrame, Session};

/// The tier, the runtime and what an extension provides need a checked package, so they come when `LOAD` can finish.
const SHOW_EXTENSIONS: &[CommandColumn] = &[
    CommandColumn::new("name"),
    CommandColumn::new("version"),
    CommandColumn::new("sha256"),
];

impl Session {
    /// `[FORCE] INSTALL name FROM '<file>' | '<https URL>' [VERSION 'v']`.
    pub(crate) async fn exec_install(
        &self,
        statement: InstallExtension,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let InstallExtension {
            name,
            source,
            version,
            force,
            span: _,
        } = statement;
        let Some(ExtensionSource::Location(address)) = source else {
            return Err(unsupported_statement(
                "INSTALL without FROM '<package file>'",
            ));
        };
        let bundle = format!("{address}.sigstore.json");
        let settings = self.state.runtime.extensions.clone();
        let limit = settings.max_package_bytes;
        // Both files are authorized before either is read, and a wrong setting is reported before a download.
        let (shown, package, signature, (store, verifier)) = if is_local(&address) {
            let (package, shown) = self.readable_file(&address, "INSTALL FROM", env).await?;
            let (bundle, _) = self.readable_file(&bundle, "INSTALL FROM", env).await?;
            let settings = settings.clone();
            self.blocking(move || {
                let trust = (settings.store()?, settings.verifier()?);
                let (package, signature) = read_files(&shown, &package, &bundle, limit)?;
                Ok((shown, package, signature, trust))
            })
            .await?
        } else if is_web(&address) {
            let package = self.readable_address(&address, env).await?;
            let bundle = self.readable_address(&bundle, env).await?;
            let checked = settings.clone();
            let trust = self
                .blocking(move || Ok((checked.store()?, checked.verifier()?)))
                .await?;
            let (package, signature) = download(&package, &bundle, limit, env).await?;
            (address, package, signature, trust)
        } else {
            return Err(unsupported_statement(
                "INSTALL FROM an address that is not https://",
            ));
        };
        // The names of extensions are lower case; SQL names are not case-sensitive.
        let name = name.to_ascii_lowercase();
        self.blocking(move || {
            let request = Request {
                shown: &shown,
                name: Some(&name),
                version: version.as_deref(),
            };
            let checked = store.install(
                &package,
                signature.as_deref(),
                request,
                &settings.policy,
                &verifier,
                limit,
                force,
            )?;
            if checked.signer().is_none() {
                tracing::warn!(
                    extension = %name,
                    sha256 = %checked.digest(),
                    "installed an unsigned extension (krishiv.extensions.allowUnsigned is on)"
                );
            }
            Ok(())
        })
        .await?;
        self.empty_frame().await
    }

    /// `LOAD [EXTENSION] name` (the newest installed version) or `LOAD [EXTENSION] '<file>'`.
    pub(crate) async fn exec_load(
        &self,
        statement: LoadExtension,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let settings = self.state.runtime.extensions.clone();
        let checked = match statement.target {
            LoadTarget::Name(name) => {
                // The names of extensions are lower case; SQL names are not case-sensitive.
                let name = name.to_ascii_lowercase();
                self.blocking(move || {
                    let store = settings.store()?;
                    let verifier = settings.verifier()?;
                    let version = store.newest(&name)?;
                    let limit = settings.max_package_bytes;
                    Ok(store.load(&name, &version, &settings.policy, &verifier, limit)?)
                })
                .await?
            }
            LoadTarget::Path(file) => {
                if !is_local(&file) {
                    return Err(unsupported_statement("LOAD from an address"));
                }
                let (package, shown) = self.readable_file(&file, "LOAD from", env).await?;
                let (bundle, _) = self
                    .readable_file(&format!("{file}.sigstore.json"), "LOAD from", env)
                    .await?;
                self.blocking(move || {
                    let verifier = settings.verifier()?;
                    let limit = settings.max_package_bytes;
                    let (bytes, signature) = read_files(&shown, &package, &bundle, limit)?;
                    let request = Request {
                        shown: &shown,
                        name: None,
                        version: None,
                    };
                    let signature = signature.as_deref();
                    let policy = &settings.policy;
                    Ok(check(&bytes, signature, request, policy, &verifier, limit)?)
                })
                .await?
            }
        };
        let manifest = checked.manifest();
        for function in &manifest.provides.functions {
            self.check_extension_function(function)
                .map_err(|reason| ExtensionError::Invalid {
                    extension: manifest.name.clone(),
                    refusal: Refusal::Manifest(reason),
                })?;
        }
        if checked.signer().is_none() {
            tracing::warn!(
                extension = %manifest.name,
                sha256 = %checked.digest(),
                "an unsigned extension passed the checks of LOAD (krishiv.extensions.allowUnsigned is on)"
            );
        }
        Err(unsupported_statement(
            "LOAD, which needs the WebAssembly host that this build does not have,",
        ))
    }

    /// Whether the session could add `function`: its types are types of a function's signature, and no built-in
    /// has its name.
    fn check_extension_function(&self, function: &Function) -> Result<(), String> {
        let name = &function.name;
        if self.is_builtin_function(name) || self.is_table_only_function(name) {
            return Err(format!(
                "the function {name} has the name of a built-in function"
            ));
        }
        let options = self.parser_options();
        for text in function.parameters.iter().chain([&function.returns]) {
            krishiv_sql::parse_data_type(text, &options)
                .map_err(KrishivError::from)
                .and_then(|spec| data_type(&spec))
                .map_err(|e| format!("a type of the function {name} is not valid: {e}"))?;
        }
        Ok(())
    }

    /// `SHOW EXTENSIONS`: what is stored, not whether it would still pass the checks.
    pub(crate) async fn exec_show_extensions(&self) -> Result<DataFrame, KrishivError> {
        let settings = self.state.runtime.extensions.clone();
        let installed = self.blocking(move || Ok(settings.store()?.list()?)).await?;
        let rows = installed
            .into_iter()
            .map(|e| vec![Some(e.name), Some(e.version), Some(e.digest.to_string())])
            .collect();
        self.ordered_frame(SHOW_EXTENSIONS, &[], rows).await
    }

    /// The local file `text` names, with every link resolved, once the policy allows reading it, and the text
    /// that errors name it with. `command` names the statement when the text is an address.
    async fn readable_file(
        &self,
        text: &str,
        command: &str,
        env: &QueryEnv,
    ) -> Result<(PathBuf, String), KrishivError> {
        const CLASS: StatementClass = StatementClass::Admin;
        let at = self.locate_write_text(text, &BTreeMap::new(), env)?;
        if !at.display.starts_with("file:") {
            return Err(unsupported_statement(&format!("{command} an address")));
        }
        let checked = crate::access::physical(self, at, Privilege::Select, CLASS)?;
        crate::access::authorize_checked(self, &checked, &[Privilege::Select], CLASS).await?;
        // A link put at the path while the policy answered.
        crate::access::still_physical(self, &checked, Privilege::Select, CLASS)?;
        let local = checked.at.display.strip_prefix("file:");
        let path = krishiv_exec::files::native_path(local.unwrap_or(&checked.at.display));
        // The file is not read through the runtime's confined local store, so its roots are checked here,
        // whatever policy the session has.
        let roots = crate::access::allowed_roots(&self.state.runtime.config)?;
        if !roots.is_empty() && !roots.iter().any(|root| path.starts_with(root)) {
            let shown = &checked.shown;
            return Err(crate::access::unresolved(
                self,
                CLASS,
                shown,
                Privilege::Select,
            ));
        }
        Ok((path, checked.shown))
    }

    /// The object a web address names, once the policy allows reading it. Nothing is requested here.
    async fn readable_address(
        &self,
        url: &str,
        env: &QueryEnv,
    ) -> Result<LocatedPath, KrishivError> {
        const CLASS: StatementClass = StatementClass::Admin;
        let at = self.locate_write_text(url, &BTreeMap::new(), env)?;
        let checked = crate::access::physical(self, at, Privilege::Select, CLASS)?;
        crate::access::authorize_checked(self, &checked, &[Privilege::Select], CLASS).await?;
        Ok(checked.at)
    }

    /// Runs file and signature work off the async threads.
    async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.state
            .runtime
            .executor
            .spawn_blocking(Box::new(move || drop(tx.send(work()))))
            .await?;
        rx.await
            .map_err(|_| internal("an extension command ended without a result".to_owned()))?
    }
}

/// The package and its signature bundle, `None` when the server has no bundle: whether an unsigned package may be
/// installed is for the checks to say.
async fn download(
    package: &LocatedPath,
    bundle: &LocatedPath,
    limit: usize,
    env: &QueryEnv,
) -> Result<(Vec<u8>, Option<Vec<u8>>), KrishivError> {
    let get = async |at: &LocatedPath, limit: usize| {
        let limit = u64::try_from(limit).unwrap_or(u64::MAX);
        env.io.get_object_up_to(&at.store, &at.path, limit).await
    };
    let invalid = |refusal| ExtensionError::Invalid {
        extension: package.display.clone(),
        refusal,
    };
    let bytes = match get(package, limit).await? {
        ObjectUpTo::Found(bytes) => bytes.to_vec(),
        ObjectUpTo::TooLarge(size) => {
            let size = usize::try_from(size).unwrap_or(usize::MAX);
            return Err(invalid(Refusal::TooLarge { size, limit }).into());
        }
        _ => {
            return Err(ExtensionError::NotAvailable {
                extension: package.display.clone(),
                reason: "there is no such file".to_owned(),
            }
            .into());
        }
    };
    let signature = match get(bundle, MAX_BUNDLE_BYTES).await? {
        ObjectUpTo::Found(bytes) => Some(bytes.to_vec()),
        ObjectUpTo::TooLarge(_) => {
            return Err(invalid(Refusal::Signature("the bundle is too large".to_owned())).into());
        }
        _ => None,
    };
    Ok((bytes, signature))
}

/// Whether `text` is a web address. The store layer refuses `http://` for any host but this machine.
fn is_web(text: &str) -> bool {
    text.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("http")
    })
}

/// Whether `text` is a path of this machine by its form. Checked before a store is built for it.
fn is_local(text: &str) -> bool {
    match text.split_once("://") {
        Some((scheme, _)) => scheme.eq_ignore_ascii_case("file"),
        None => true,
    }
}
