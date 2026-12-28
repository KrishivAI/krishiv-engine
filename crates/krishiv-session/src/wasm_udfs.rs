// SPDX-License-Identifier: Apache-2.0
//! `CREATE TEMPORARY FUNCTION ... LANGUAGE WASM AS '<base64 module>'`: the session's WebAssembly
//! functions and how they are created. The definitions are always here; compiling and running a
//! module needs the `extensions-wasm` feature (`krishiv-ext-wasm`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use krishiv_common::config::{
    Config, ConfigValue, UDF_WASM_BATCH_TIMEOUT, UDF_WASM_ENABLED, UDF_WASM_MEMORY_LIMIT,
};
use krishiv_common::error::{
    DuplicateRoutineParameterNames, KrishivError, KrishivUdfLanguageDisabled, RoutineAlreadyExists,
};
use krishiv_common::redact::RedactedSql;
use krishiv_plan::analyzer::{
    ArgType, CallTypes, FunctionEntry, FunctionLookup, InputType, Inputs,
};
use krishiv_plan::{FunctionId, FunctionKind};
use krishiv_sql::ast::{ColumnName, CreateFunction, FunctionBodyKind, FunctionReturnsKind};
use krishiv_types::DataType;

use crate::command::{data_type, list, not_null, quote, unsupported};
use crate::udfs::exact_arity;
use crate::{DataFrame, Privilege, Securable, Session, StatementClass};

/// A loaded module; without the feature there is none, and `load` always fails.
#[cfg(feature = "extensions-wasm")]
type Loaded = krishiv_ext_wasm::WasmFunction;
#[cfg(not(feature = "extensions-wasm"))]
type Loaded = ();

/// What a WebAssembly function is created with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WasmUdfDef {
    /// The name, as written (resolved case-insensitively).
    pub(crate) name: String,
    /// The declared parameter types; arguments are cast to them.
    pub(crate) params: Vec<DataType>,
    /// The declared return type. Results are always nullable.
    pub(crate) result: DataType,
    /// Cleared by `NOT DETERMINISTIC`.
    pub(crate) deterministic: bool,
    /// The digest of the module and its setup, which plans carry.
    pub(crate) digest: [u8; 32],
}

/// The functions by lower-case name with their versions.
#[derive(Default, Clone)]
struct Inner {
    functions: HashMap<String, (Arc<WasmUdfDef>, u32)>,
    /// The last version of each name; shared by the copies, whose functions share one runtime.
    versions: Arc<Mutex<HashMap<String, u32>>>,
    epoch: u64,
}

/// The WebAssembly functions of a session.
#[derive(Default)]
pub(crate) struct WasmUdfLibrary {
    inner: RwLock<Inner>,
    /// Holds every version ever registered, because a running or lazy plan names only name,
    /// version and digest; made by the first function.
    #[cfg(feature = "extensions-wasm")]
    runtime: Arc<std::sync::OnceLock<Arc<krishiv_ext_wasm::WasmUdfs>>>,
}

impl WasmUdfLibrary {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// The same functions, changed independently from now on (a cloned session).
    pub(crate) fn copy(&self) -> Self {
        Self {
            inner: RwLock::new(self.read().clone()),
            #[cfg(feature = "extensions-wasm")]
            runtime: Arc::clone(&self.runtime),
        }
    }

    /// Adds `def`, or with `or_replace` replaces the function of its name for queries analyzed
    /// from now on. Without it a taken name is left as it is and the result is `false`: the check
    /// and the insertion are under one lock, so of two concurrent statements one wins.
    fn register(&self, def: WasmUdfDef, loaded: Loaded, or_replace: bool) -> bool {
        let key = def.name.to_lowercase();
        let mut inner = self.write();
        if !or_replace && inner.functions.contains_key(&key) {
            return false;
        }
        let version = {
            let mut versions = inner
                .versions
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let last = versions.entry(key.clone()).or_default();
            *last = last.saturating_add(1);
            *last
        };
        self.install(&key, version, loaded);
        inner.functions.insert(key, (Arc::new(def), version));
        inner.epoch = inner.epoch.wrapping_add(1);
        true
    }

    #[cfg(feature = "extensions-wasm")]
    fn install(&self, key: &str, version: u32, loaded: Loaded) {
        if let Some(runtime) = self.runtime.get() {
            runtime.register(key, version, loaded);
        }
    }

    #[cfg(not(feature = "extensions-wasm"))]
    #[expect(clippy::unused_self, reason = "the signature of the feature's version")]
    fn install(&self, _key: &str, _version: u32, (): Loaded) {}

    /// What runs the functions of this session's plans; `None` before the first function.
    #[cfg(feature = "extensions-wasm")]
    pub(crate) fn runtime(&self) -> Option<Arc<dyn krishiv_exec::python_eval::UdfRuntime>> {
        let runtime = Arc::clone(self.runtime.get()?);
        Some(runtime)
    }

    /// The function `name` (lower-case).
    pub(crate) fn get(&self, name: &str) -> Option<Arc<WasmUdfDef>> {
        self.read()
            .functions
            .get(name)
            .map(|(def, _)| Arc::clone(def))
    }

    /// Changes with every change of the library.
    pub(crate) fn version(&self) -> u64 {
        self.read().epoch
    }

    /// The names, lower-case, in no order.
    pub(crate) fn names(&self) -> Vec<String> {
        self.read().functions.keys().cloned().collect()
    }

    /// Removes `name` (lower-case); whether it was there. Plans that call it still run.
    pub(crate) fn drop_function(&self, name: &str) -> bool {
        let mut inner = self.write();
        let dropped = inner.functions.remove(name).is_some();
        if dropped {
            inner.epoch = inner.epoch.wrapping_add(1);
        }
        dropped
    }

    /// The analyzer's entry of `name` (lower-case).
    pub(crate) fn entry(&self, name: &str) -> Option<FunctionEntry> {
        let (def, version) = self.read().functions.get(name).cloned()?;
        let inputs = def.params.iter().cloned().map(InputType::Exact).collect();
        let result = def.result.clone();
        Some(FunctionEntry {
            id: FunctionId::WasmUdf {
                name: name.into(),
                version,
                digest: def.digest,
            },
            kind: FunctionKind::Scalar,
            arity: exact_arity(def.params.len(), def.params.len().to_string()),
            inputs: Inputs::Expects(inputs),
            result: Arc::new(move |_: &CallTypes<'_>| {
                Ok(ArgType {
                    data_type: Some(result.clone()),
                    nullable: true,
                })
            }),
            deterministic: def.deterministic,
        })
    }
}

/// What a module is loaded with.
#[cfg_attr(
    not(feature = "extensions-wasm"),
    expect(dead_code, reason = "a build without the feature loads no module")
)]
struct Module<'a> {
    source: Source<'a>,
    deterministic: bool,
    config: &'a Config,
}

impl WasmUdfLibrary {
    /// Compiles `module` and starts it once.
    #[cfg(feature = "extensions-wasm")]
    async fn load(
        &self,
        name: &str,
        module: Module<'_>,
    ) -> Result<([u8; 32], Loaded), KrishivError> {
        use krishiv_ext_wasm::{Limits, Registration, WasmHost, WasmUdfs};
        // One host for the process: its threads and its compiled modules serve every session.
        static HOST: std::sync::OnceLock<WasmHost> = std::sync::OnceLock::new();
        let host = match HOST.get() {
            Some(host) => host,
            None => {
                let host = WasmHost::try_new(Limits::default())?;
                HOST.get_or_init(|| host)
            }
        };
        let runtime = self
            .runtime
            .get_or_init(|| Arc::new(WasmUdfs::new(host.clone())));
        #[cfg(feature = "extensions-js")]
        let setup;
        let (mut udf, memory) = match module.source {
            Source::Wasm(wasm) => (Registration::new(wasm), &UDF_WASM_MEMORY_LIMIT),
            #[cfg(feature = "extensions-js")]
            Source::Script {
                language,
                declared,
                body,
            } => {
                setup = crate::js_udfs::setup(host, language, declared, body).await?;
                let mut udf = Registration::new(krishiv_ext_js::JAVASCRIPT_MODULE);
                udf.setup = Some(&setup);
                (udf, &krishiv_common::config::UDF_JAVASCRIPT_MEMORY_LIMIT)
            }
        };
        udf.deterministic = module.deterministic;
        if let Some(limit) = module.config.get(memory).and_then(ConfigValue::as_size) {
            udf.memory = usize::try_from(limit).unwrap_or(usize::MAX);
        }
        if let Some(limit) = module
            .config
            .get(&UDF_WASM_BATCH_TIMEOUT)
            .and_then(ConfigValue::as_duration)
        {
            udf.batch_time = limit;
        }
        let function = runtime.host().load(name, &udf).await?;
        Ok((function.digest(), function))
    }

    #[cfg(not(feature = "extensions-wasm"))]
    #[expect(
        clippy::unused_async,
        reason = "the signature of the feature's version"
    )]
    async fn load(
        &self,
        _name: &str,
        Module {
            source: Source::Wasm(_),
            deterministic: _,
            config,
        }: Module<'_>,
    ) -> Result<([u8; 32], Loaded), KrishivError> {
        let _limits = (
            config
                .get(&UDF_WASM_MEMORY_LIMIT)
                .and_then(ConfigValue::as_size),
            config
                .get(&UDF_WASM_BATCH_TIMEOUT)
                .and_then(ConfigValue::as_duration),
        );
        Err(not_built("WASM", "extensions-wasm"))
    }
}

/// Where a module comes from.
#[cfg_attr(
    not(feature = "extensions-wasm"),
    expect(dead_code, reason = "a build without the feature loads no module")
)]
enum Source<'a> {
    /// The user's own module.
    Wasm(&'a [u8]),
    /// The JavaScript module, set up with a function body.
    #[cfg(feature = "extensions-js")]
    Script {
        language: krishiv_ext_js::Language,
        declared: &'a Declared,
        body: &'a str,
    },
}

/// The refusal of a build without `feature`.
fn not_built(language: &str, feature: &str) -> KrishivError {
    unsupported(&format!(
        "LANGUAGE {language} functions in a build without the {feature} feature"
    ))
}

/// The script language named `language`, if this build runs it.
#[cfg(feature = "extensions-js")]
fn script_language(language: &str) -> Option<krishiv_ext_js::Language> {
    krishiv_ext_js::Language::from_name(language)
}

#[cfg(not(feature = "extensions-js"))]
fn script_language(_language: &str) -> Option<std::convert::Infallible> {
    None
}

/// The module in the base64 text `body`, which is often wrapped to lines.
fn module_bytes(body: &str) -> Result<Vec<u8>, KrishivError> {
    let text: String = body.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    krishiv_kernels::binary_style::base64_decode(&text)
        .ok_or_else(|| unsupported("a LANGUAGE WASM function whose body is not a base64 module"))
}

/// The declaration of a function whose body is not SQL.
pub(crate) struct Declared {
    pub(crate) name: String,
    /// The names, as written, and the types.
    pub(crate) params: Vec<(String, DataType)>,
    pub(crate) result: DataType,
}

impl Session {
    /// `CREATE [OR REPLACE] TEMPORARY FUNCTION name(params) RETURNS type LANGUAGE language [NOT
    /// DETERMINISTIC] AS 'body'` for a `language` other than SQL. `WASM` takes a base64 module
    /// with the guest interface of `krishiv-ext-wasm`; it is compiled and started here, so a
    /// broken module is refused now. Needs `Usage` on `System("udf")`, as Python UDFs do.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for another language, a function that is not temporary,
    /// parameter defaults and a build without `extensions-wasm`; `KRISHIV_UDF_LANGUAGE_DISABLED`
    /// where the operator does not allow it; `KRISHIV_INSUFFICIENT_PERMISSIONS`;
    /// `ROUTINE_ALREADY_EXISTS`; `DUPLICATE_ROUTINE_PARAMETER_NAMES`; `FAILED_EXECUTE_UDF` for a
    /// module that does not load.
    pub(crate) async fn exec_create_language_function(
        &self,
        f: &CreateFunction,
        redacted: &RedactedSql,
        language: &str,
    ) -> Result<DataFrame, KrishivError> {
        let (feature, built) = match language.to_ascii_uppercase().as_str() {
            "WASM" => ("extensions-wasm", cfg!(feature = "extensions-wasm")),
            "JAVASCRIPT" | "TYPESCRIPT" => ("extensions-js", cfg!(feature = "extensions-js")),
            _ => return Err(unsupported(&format!("LANGUAGE {language} functions"))),
        };
        let language = language.to_ascii_uppercase();
        if !built {
            return Err(not_built(&language, feature));
        }
        let config = self.state.runtime.current_config();
        let allowed = config
            .get(&UDF_WASM_ENABLED)
            .and_then(ConfigValue::as_bool)
            .unwrap_or_else(|| self.state.principal.tenant.is_none());
        if !allowed {
            return Err(KrishivUdfLanguageDisabled { language }.into());
        }
        self.authorize_privilege(
            &Securable::System("udf".to_owned()),
            Privilege::Usage,
            StatementClass::Ddl,
        )
        .await?;
        let declared = self.declare_language_function(f, redacted, &language)?;
        let FunctionBodyKind::Source(body) = &f.body.kind else {
            return Err(unsupported(&format!(
                "a LANGUAGE {language} function whose body is not a string after AS"
            )));
        };
        let decoded;
        let source = match script_language(&language) {
            #[cfg(feature = "extensions-js")]
            Some(language) => Source::Script {
                language,
                declared: &declared,
                body,
            },
            _ => {
                decoded = module_bytes(body)?;
                Source::Wasm(&decoded)
            }
        };
        let deterministic = f.characteristics.deterministic.unwrap_or(true);
        let library = &self.state.wasm_udfs;
        let (digest, loaded) = library
            .load(
                &declared.name,
                Module {
                    source,
                    deterministic,
                    config: &config,
                },
            )
            .await?;
        let Declared {
            name,
            params,
            result,
        } = declared;
        // Loading took time: another statement may have taken the name.
        self.check_language_function_name(&name, f.or_replace)?;
        let key = name.to_lowercase();
        if !library.register(
            WasmUdfDef {
                name: name.clone(),
                params: params.into_iter().map(|(_, t)| t).collect(),
                result,
                deterministic,
                digest,
            },
            loaded,
            f.or_replace,
        ) {
            return Err(routine_exists(&name));
        }
        // A SQL function would hide the new one.
        self.state.sql_functions.drop_function(&key);
        self.empty_frame().await
    }

    /// Checks everything of `f` but its body.
    fn declare_language_function(
        &self,
        f: &CreateFunction,
        redacted: &RedactedSql,
        language: &str,
    ) -> Result<Declared, KrishivError> {
        if !f.temporary {
            return Err(unsupported(&format!(
                "LANGUAGE {language} functions without TEMPORARY"
            )));
        }
        let Some(part) = f.name.parts.last() else {
            return Err(unsupported("a function without a name"));
        };
        let name = part.value.clone();
        self.check_language_function_name(&name, f.or_replace)?;
        let result = match f.returns.as_ref().map(|r| &r.kind) {
            Some(FunctionReturnsKind::Type(spec)) => data_type(spec)?,
            Some(_) => {
                return Err(unsupported(&format!("LANGUAGE {language} table functions")));
            }
            None => {
                return Err(unsupported(&format!(
                    "a LANGUAGE {language} function without RETURNS"
                )));
            }
        };
        if f.params.iter().any(|p| p.not_null) {
            return Err(not_null(redacted, f.params_span));
        }
        let fold = |s: &str| {
            if self.query_env().analysis.conf.case_sensitive {
                s.to_owned()
            } else {
                s.to_lowercase()
            }
        };
        let (mut seen, mut repeated) = (Vec::new(), Vec::new());
        let mut params = Vec::with_capacity(f.params.len());
        for p in &f.params {
            let ColumnName::Ident(ident) = &p.name else {
                return Err(unsupported("IDENTIFIER(...) as a parameter name"));
            };
            if p.default.is_some() {
                return Err(unsupported(&format!(
                    "parameter defaults of LANGUAGE {language} functions"
                )));
            }
            let key = fold(&ident.value);
            if !seen.contains(&key) {
                seen.push(key);
            } else if !repeated.contains(&key) {
                repeated.push(key);
            }
            params.push((ident.value.clone(), data_type(&p.data_type)?));
        }
        if !repeated.is_empty() {
            return Err(DuplicateRoutineParameterNames {
                routine_name: name,
                names: list(&repeated),
            }
            .into());
        }
        Ok(Declared {
            name,
            params,
            result,
        })
    }

    /// `ROUTINE_ALREADY_EXISTS` unless `name` is free, or names a SQL or WebAssembly function of
    /// this session and `or_replace` is set.
    fn check_language_function_name(
        &self,
        name: &str,
        or_replace: bool,
    ) -> Result<(), KrishivError> {
        let key = name.to_lowercase();
        let ours = self.state.wasm_udfs.get(&key).is_some();
        let snapshot = self.state.sql_functions.snapshot();
        let sql = snapshot.get(&key).is_some();
        let found = !snapshot.dropped_table(&key)
            && !matches!(
                self.state
                    .functions
                    .lookup(std::slice::from_ref(&key), self.state.profile),
                FunctionLookup::NotFound
            );
        if (found || sql) && !(or_replace && (ours || (sql && !found))) {
            return Err(routine_exists(name));
        }
        Ok(())
    }
}

/// `ROUTINE_ALREADY_EXISTS` of the function `name`.
fn routine_exists(name: &str) -> KrishivError {
    RoutineAlreadyExists {
        new_routine_type: "function".to_owned(),
        routine_name: quote(name),
        existing_routine_type: "function".to_owned(),
    }
    .into()
}
