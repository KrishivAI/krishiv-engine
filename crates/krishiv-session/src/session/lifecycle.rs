// SPDX-License-Identifier: Apache-2.0
//! A session's place on its engine runtime (design P2-E1): child sessions,
//! closing, and per-statement options. A child of `session` so that it reads
//! the session's private state and keeps `session.rs` from growing
//! (`cargo xtask file-size`).

use std::sync::Arc;
use std::sync::atomic::Ordering;

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64};

use krishiv_common::config::{Config, ConfigValue, QUERY_MAX_SCAN_BYTES, SESSION_MEMORY_LIMIT};
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::DefaultPlanner;
use krishiv_memory::{MemoryPool, RelationStore};
use krishiv_plan::analyzer::FunctionRegistry;
use krishiv_udf_sdk::UdfLibrary;

use super::{Session, SessionMode, SessionParts, SessionState};
use crate::admission::Unlimited;
use crate::cache::RelationCache;
use crate::catalog::SessionCatalog;
use crate::conf::ConfStore;
use crate::dataframe::DataFrame;
use crate::runtime::{Attached, EngineRuntime};
use crate::sql_functions::SqlFunctions;
use crate::udfs::SessionFunctions;
use crate::variables::SessionVariables;

/// What [`Session::sql_command`] ran.
#[cfg(feature = "unstable-ir")]
#[expect(
    missing_debug_implementations,
    reason = "a `DataFrame` has no `Debug`; neither has what holds one"
)]
#[non_exhaustive]
pub enum SqlOutcome {
    /// A query: analyzed, not run; its rows come from the frame.
    Query(DataFrame),
    /// A command (`SET`, `CREATE VIEW`, `INSERT`, `SHOW`, ...), already run; the frame holds its
    /// result rows.
    Command(DataFrame),
}

/// What [`Session::sql_query_with`] found: a query, analyzed and not run, or the class of a
/// statement that is not one, which was neither authorized nor run.
#[cfg(feature = "unstable-ir")]
#[expect(
    missing_debug_implementations,
    reason = "a `DataFrame` has no `Debug`; neither has what holds one"
)]
#[expect(
    clippy::large_enum_variant,
    reason = "a return value matched at once, as `SqlOutcome`; boxing the frame buys nothing"
)]
#[non_exhaustive]
pub enum SqlQuery {
    /// A query: analyzed (the policy asked), not run.
    Query(DataFrame),
    /// A statement that is not a query (a command, `SHOW`, `EXPLAIN`, ...), with its class.
    NotAQuery(crate::StatementClass),
}

#[cfg(feature = "unstable-ir")]
impl SqlQuery {
    /// The query's frame.
    ///
    /// # Errors
    /// `KRISHIV_FLIGHT_SQL_NOT_A_QUERY` (55000) for a statement that is not a query.
    pub fn into_query(self) -> Result<DataFrame, KrishivError> {
        match self {
            Self::Query(df) => Ok(df),
            Self::NotAQuery(class) => Err(super::ran::not_a_query(class)),
        }
    }
}

impl Session {
    /// A handle of the session `state`, with nothing of one statement.
    pub(crate) fn of_state(state: Arc<SessionState>) -> Self {
        Self {
            state,
            locals: Arc::from([]),
            operation: None,
            deadline: None,
            query_start: None,
            drain_exempt: false,
            unlisted: false,
            keep_stored_views: false,
            write_open: false,
            request_tags: Arc::from([]),
            platform_tags: crate::auth::PlatformTags::default(),
            inbound_trace: None,
            inbound_baggage: Arc::from([]),
            request_inbound: None,
        }
    }

    /// A session on `runtime` with configuration `config`.
    pub(super) fn on_runtime(
        runtime: Arc<EngineRuntime>,
        config: Config,
        parts: SessionParts,
    ) -> Self {
        let store = Arc::clone(&runtime.catalog_store);
        Self::on_store(runtime, store, config, parts)
    }

    /// [`Self::on_runtime`] over the catalog entries of `store`.
    fn on_store(
        runtime: Arc<EngineRuntime>,
        store: Arc<crate::store::InMemoryCatalogStore>,
        config: Config,
        parts: SessionParts,
    ) -> Self {
        let catalog = SessionCatalog::over(
            store,
            Arc::clone(&runtime.warehouse),
            runtime
                .global_views
                .of(crate::sessions::owner_key(&parts.principal)),
        );
        // `krishiv.catalog.default` (Spark's `spark.sql.defaultCatalog`): a new session starts in
        // it when its principal sees it (design P3-T067 §2.4), else in `spark_catalog`.
        if let Some(default) = runtime.catalogs.default_catalog()
            && runtime
                .catalogs
                .catalog(default, parts.principal.tenant.as_deref())
                .is_some()
        {
            catalog.use_catalog(default);
        }
        let seed = Seed {
            conf: ConfStore::new(config).with_profile(parts.profile),
            catalog,
            variables: SessionVariables::default(),
            udfs: Arc::new(UdfLibrary::new()),
            // Per session, as Spark's `spark.udf.register`: a new session does
            // not see another's Python UDFs.
            python_udfs: crate::python_udfs::PythonUdfLibrary::new(),
            wasm_udfs: crate::wasm_udfs::WasmUdfLibrary::default(),
            python_runtime: None,
            sql_functions: SqlFunctions::default(),
            relations: RelationStore::new(),
            connectors: krishiv_exec::connector::ConnectorRegistry::new(),
            plan_ids: 0,
            sql_sources: 1,
            cwd: None,
        };
        Self::seeded(runtime, parts, seed)
    }

    /// A session of `parts` on `runtime` starting from `seed`'s state.
    fn seeded(runtime: Arc<EngineRuntime>, parts: SessionParts, mut seed: Seed) -> Self {
        // A server runtime's catalogs are declared at startup only (design P3-T067 §2.2).
        seed.conf.static_catalogs =
            runtime.catalogs.mode() == crate::catalog_decl::DeclMode::Server;
        let tenant = parts.principal.tenant.as_deref();
        let visible: Vec<String> = runtime
            .catalogs
            .visible(tenant)
            .map(|d| d.name.clone())
            .collect();
        seed.conf.start_catalog = Some(Arc::new(crate::conf::StartCatalog {
            // As `on_runtime` chose it.
            start: runtime
                .catalogs
                .default_catalog()
                .filter(|d| visible.iter().any(|c| c.eq_ignore_ascii_case(d)))
                .unwrap_or(crate::catalog::CATALOG)
                .to_owned(),
            visible,
        }));
        let config = seed.conf.snapshot();
        let runtime_admission = runtime.admission.clone();
        let queries = Arc::new(crate::system::QueryLog::new(
            Arc::clone(&runtime.history),
            &parts.principal,
        ));
        // Without a session limit the session level is skipped: queries stay
        // children of the root, so `system.memory` shows what it always did.
        let memory: Arc<dyn MemoryPool> = match config
            .get(&SESSION_MEMORY_LIMIT)
            .and_then(ConfigValue::as_size)
        {
            Some(limit) => runtime.memory_tree.tenant(
                &format!("session:{}", queries.session_id()),
                Some(usize::try_from(limit).unwrap_or(usize::MAX)),
            ),
            None => runtime.memory(),
        };
        let cache = RelationCache::on(
            &memory,
            &runtime.invalidation,
            Some(crate::cache::CacheDisk {
                executor: Arc::clone(&runtime.executor),
                spill: Arc::clone(&runtime.spill),
                config: krishiv_memory::SpillConfig::from_config(&runtime.config),
                held: None,
            }),
        );
        let io = Arc::clone(&runtime.io);
        let cwd = seed.cwd.unwrap_or_else(|| {
            std::env::current_dir()
                .ok()
                .and_then(|d| d.to_str().map(str::to_owned))
                .unwrap_or_else(|| "/".to_owned())
        });
        let udfs = seed.udfs;
        let python_udfs = Arc::new(seed.python_udfs);
        let wasm_udfs = Arc::new(seed.wasm_udfs);
        let base_functions = parts.functions;
        let functions = match base_functions.clone() {
            Some(f) => Arc::new(
                SessionFunctions::with_registry(f, Arc::clone(&udfs))
                    .with_python(Arc::clone(&python_udfs))
                    .with_wasm(Arc::clone(&wasm_udfs)),
            ) as Arc<dyn FunctionRegistry>,
            None => Arc::new(
                SessionFunctions::new(Arc::clone(&udfs))
                    .with_python(Arc::clone(&python_udfs))
                    .with_wasm(Arc::clone(&wasm_udfs)),
            ) as Arc<dyn FunctionRegistry>,
        };
        let session = Self::of_state(Arc::new(SessionState {
            conf: Arc::new(seed.conf),
            catalog: Arc::new(seed.catalog),
            cache,
            analyzer: krishiv_plan::analyzer::CachingAnalyzer::new(),
            variables: Arc::new(seed.variables),
            profile: parts.profile,
            principal: parts.principal,
            policy: parts.policy,
            mode: parts.mode,
            data_only: parts.data_only,
            managed: parts.managed,
            check: parts.check,
            hides_history: parts.hides_history,
            grants: parts.grants,
            functions,
            base_functions,
            udfs,
            python_udfs,
            wasm_udfs,
            python_runtime: Mutex::new(seed.python_runtime),
            persisted_functions: Mutex::new(None),
            connectors: Arc::new(seed.connectors),
            sql_functions: seed.sql_functions,
            commit_log_probes: Mutex::new(HashMap::new()),
            number: runtime.next_session(),
            closed: AtomicBool::new(false),
            grant: crate::session_grant::GrantHolder::default(),
            activity: crate::sessions::Activity::default(),
            runtime,
            memory,
            relations: seed.relations,
            io,
            cwd,
            planner: Arc::new(DefaultPlanner),
            plan_ids: AtomicI64::new(seed.plan_ids),
            // One session id for traces and `system.queries`.
            session_id: queries.session_id().to_owned(),
            queries,
            admission: parts
                .admission
                .or(runtime_admission)
                .unwrap_or_else(|| Arc::new(Unlimited)),
            statements: AtomicU64::new(0),
            sql_sources: AtomicU32::new(seed.sql_sources),
            denials: std::sync::OnceLock::new(),
            inbound: Mutex::new(None),
            #[cfg(feature = "streaming")]
            streams: Arc::new(crate::stream::SessionStreams::new()),
        }));
        if let Some(grants) = &session.state.grants {
            grants.bind_catalog(&session.state.catalog.store);
        }
        session
            .state
            .runtime
            .sessions
            .register(session.state.number, Arc::downgrade(&session.state));
        session
    }

    /// A new session on the same runtime, run by the same principal under
    /// the same access policy, Spark profile and function registry: fresh
    /// temporary views, variables, UDFs, tags and configuration (the
    /// runtime's, without this session's changes), as Spark's
    /// `newSession()`.
    ///
    /// ```
    /// let a = krishiv_session::Session::builder()
    ///     .config("spark.sql.caseSensitive", "true")
    ///     .build()?;
    /// a.conf().set("spark.sql.ansi.enabled", "false")?;
    /// let b = a.new_session();
    /// assert!(std::sync::Arc::ptr_eq(a.runtime(), b.runtime()));
    /// assert_eq!(b.conf().get("spark.sql.ansi.enabled").as_deref(), Some("true"));
    /// assert_eq!(b.conf().get("spark.sql.caseSensitive").as_deref(), Some("true"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn new_session(&self) -> Self {
        self.new_session_with_profile(self.state.profile)
    }

    /// [`Self::new_session`] under another Spark profile: a server's session for a client that
    /// declares an older Spark version (ADR 0003 update 2026-11-27).
    ///
    /// ```
    /// use krishiv_plan::analyzer::SparkProfile;
    /// let a = krishiv_session::Session::new()?;
    /// let b = a.new_session_with_profile(SparkProfile::V3_5);
    /// assert_eq!(b.spark_profile(), SparkProfile::V3_5);
    /// assert_eq!(b.conf().get("spark.sql.ansi.enabled").as_deref(), Some("false"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn new_session_with_profile(&self, profile: krishiv_plan::analyzer::SparkProfile) -> Self {
        let state = &self.state;
        let runtime = Arc::clone(&state.runtime);
        let parts = SessionParts {
            profile,
            principal: Arc::clone(&state.principal),
            policy: Arc::clone(&state.policy),
            grants: state.grants.clone(),
            functions: state.base_functions.clone(),
            admission: Some(Arc::clone(&state.admission)),
            mode: state.mode,
            data_only: state.data_only,
            managed: state.managed.clone(),
            check: state.check.clone(),
            hides_history: state.hides_history,
        };
        // The runtime's starting configuration, validated when it was built
        // (for a private runtime, the builder's configuration).
        let config = runtime.current_config();
        inherit_denials(self, Self::on_runtime(runtime, config, parts))
    }

    /// [`Self::new_session_with_profile`] whose policy is this session's wrapped in
    /// [`crate::ReadOnlyPolicy`] for the new session's life: the session a caller gets when it
    /// asks for one that only reads (ON-E1, the Connect header `x-krishiv-read-only`) from a
    /// server whose sessions keep the base session's rights (`krishiv.start_local()`).
    ///
    /// ```
    /// use krishiv_plan::analyzer::SparkProfile;
    /// let a = krishiv_session::Session::new()?;
    /// let b = a.new_read_only_session_with_profile(SparkProfile::V3_5);
    /// assert_eq!(b.spark_profile(), SparkProfile::V3_5);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn new_read_only_session_with_profile(
        &self,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        let state = &self.state;
        let runtime = Arc::clone(&state.runtime);
        let parts = SessionParts {
            profile,
            principal: Arc::clone(&state.principal),
            policy: Arc::new(crate::ReadOnlyPolicy::for_session(Arc::clone(
                &state.policy,
            ))),
            grants: state.grants.clone(),
            functions: state.base_functions.clone(),
            admission: Some(Arc::clone(&state.admission)),
            mode: self.read_only_mode(),
            data_only: state.data_only,
            managed: None,
            check: None,
            hides_history: state.hides_history,
        };
        let config = runtime.current_config();
        inherit_denials(self, Self::on_runtime(runtime, config, parts))
    }

    /// [`Self::new_session`] acting for `principal` under `policy` instead of this session's
    /// principal and policy: a server's session for one authenticated caller (P3-T002, ADR
    /// 0046), built from a base session that holds the server's runtime and profile. The
    /// principal and policy are the new session's for life.
    #[must_use]
    pub fn new_session_as(
        &self,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
    ) -> Self {
        self.new_session_as_with_profile(principal, policy, self.state.profile)
    }

    /// [`Self::new_session_as`] under another Spark profile (the Connect server's profile choice,
    /// ADR 0003 update 2026-11-27). From a read-only session (ON-E1) the new session only reads
    /// too, as [`Self::new_read_only_session_as_with_profile`] builds it: a derived session never
    /// gains the writes its base was refused.
    #[must_use]
    pub fn new_session_as_with_profile(
        &self,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        self.session_as(principal, policy, profile, SessionMode::Full, false)
    }

    /// [`Self::new_session_as_with_profile`] for a caller that asked for a session that only
    /// reads (ON-E1): `policy` is wrapped in [`crate::ReadOnlyPolicy`] and every statement that is
    /// not a read is refused before it runs, for the session's life ([`Self::is_read_only`]).
    #[must_use]
    pub fn new_read_only_session_as_with_profile(
        &self,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        self.session_as(principal, policy, profile, SessionMode::ReadOnly, false)
    }

    /// [`Self::new_read_only_session_as_with_profile`] for a caller whose statements may run
    /// built-in functions only (the MCP HTTP route): a statement that reaches a user function,
    /// written by the caller or inside a view, a row filter or a mask, is refused with
    /// `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` before any of its code runs. `${...}` in a statement is
    /// left as written, whatever `spark.sql.variable.substitute` and
    /// `krishiv.server.sql.substituteEnvironment` say.
    #[must_use]
    pub fn new_built_ins_only_session_as_with_profile(
        &self,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        self.session_as(
            principal,
            policy,
            profile,
            SessionMode::ReadOnlyBuiltins,
            false,
        )
    }

    /// The mode of a read-only session made from this one: a session that runs built-in functions
    /// only never makes one that runs more.
    fn read_only_mode(&self) -> SessionMode {
        if self.state.mode.builtins_only() {
            SessionMode::ReadOnlyBuiltins
        } else {
            SessionMode::ReadOnly
        }
    }

    /// Whether this session only reads (ON-E1): built by [`Self::new_read_only_session_as_with_profile`]
    /// or [`Self::new_read_only_session_with_profile`], copied by [`Self::clone_read_only`], or derived
    /// from such a session by
    /// [`Self::clone_session`], [`Self::new_session`] or [`Self::new_session_as`] (each keeps it).
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.state.mode.reads_only()
    }

    /// [`Self::new_session_with_profile`] whose policy is this session's wrapped in
    /// `ReadOnlyPolicy::for_no_paths_session` for the new session's life (WR-1, the Connect
    /// header `x-krishiv-no-paths`): the session runs `READ`, `WRITE` and `DDL` statements under the
    /// principal's grants and reads and writes no path. From a read-only session the new one only
    /// reads: the stricter mode wins.
    #[must_use]
    pub fn new_no_paths_session_with_profile(
        &self,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        let state = &self.state;
        if state.mode.reads_only() {
            return self.new_read_only_session_with_profile(profile);
        }
        let runtime = Arc::clone(&state.runtime);
        let managed = Arc::new(crate::grants::ManagedDirs);
        let parts = SessionParts {
            profile,
            principal: Arc::clone(&state.principal),
            policy: Arc::new(crate::ReadOnlyPolicy::for_no_paths_session(
                Arc::clone(&state.policy),
                Arc::clone(&managed),
            )),
            grants: state.grants.clone(),
            functions: state.base_functions.clone(),
            admission: Some(Arc::clone(&state.admission)),
            mode: self.no_paths_mode(),
            data_only: state.data_only,
            managed: Some(managed),
            check: None,
            hides_history: state.hides_history,
        };
        let config = runtime.current_config();
        inherit_denials(self, Self::on_runtime(runtime, config, parts))
    }

    /// [`Self::new_session_as_with_profile`] for a caller that asked for a no-paths session (WR-1):
    /// `policy` is wrapped in `ReadOnlyPolicy::for_no_paths_session`. A read-only base
    /// gives a read-only session.
    #[must_use]
    pub fn new_no_paths_session_as_with_profile(
        &self,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        self.session_as(principal, policy, profile, SessionMode::NoPaths, false)
    }

    /// [`Self::new_no_paths_session_as_with_profile`] for a caller whose statements may also run
    /// built-in functions only (a write tool of the MCP HTTP route), as
    /// [`Self::new_built_ins_only_session_as_with_profile`] does for reads: no user function runs, whoever
    /// named it, and `${...}` in a statement is left as written.
    #[must_use]
    pub fn new_built_ins_only_no_paths_session_as_with_profile(
        &self,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        self.session_as(
            principal,
            policy,
            profile,
            SessionMode::NoPathsBuiltins,
            false,
        )
    }

    /// The mode of a no-paths session made from this one: see [`Self::read_only_mode`].
    fn no_paths_mode(&self) -> SessionMode {
        if self.state.mode.builtins_only() {
            SessionMode::NoPathsBuiltins
        } else {
            SessionMode::NoPaths
        }
    }

    /// The session of an authenticated `caller` under `policy`, which decides for its role: as
    /// [`Self::new_session_as_with_profile`], read-only or no-paths when the caller asked for it
    /// ([`Authenticated::read_only`], [`Authenticated::no_paths`]; read-only wins), and data-only when
    /// the operator set it ([`Authenticated::data_only`], [`Self::is_data_only`]).
    ///
    /// [`Authenticated::read_only`]: crate::auth::Authenticated::read_only
    /// [`Authenticated::no_paths`]: crate::auth::Authenticated::no_paths
    /// [`Authenticated::data_only`]: crate::auth::Authenticated::data_only
    #[must_use]
    pub fn new_session_for(
        &self,
        caller: &crate::auth::Authenticated,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        let asked = if caller.read_only {
            SessionMode::ReadOnly
        } else if caller.no_paths {
            SessionMode::NoPaths
        } else {
            SessionMode::Full
        };
        let principal = caller.principal.clone();
        self.session_as(principal, policy, profile, asked, caller.data_only)
    }

    /// [`Self::new_session_with_profile`] that is data-only ([`Self::is_data_only`]) for the new
    /// session's life, keeping this session's mode: what a server narrows a session to when its own
    /// session factory did not.
    #[must_use]
    pub fn new_data_only_session_with_profile(
        &self,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        let state = &self.state;
        if state.data_only {
            return self.new_session_with_profile(profile);
        }
        let runtime = Arc::clone(&state.runtime);
        let parts = SessionParts {
            profile,
            principal: Arc::clone(&state.principal),
            policy: Arc::new(crate::ReadOnlyPolicy::for_data_only_session(Arc::clone(
                &state.policy,
            ))),
            grants: state.grants.clone(),
            functions: state.base_functions.clone(),
            admission: Some(Arc::clone(&state.admission)),
            mode: state.mode,
            check: state.check.clone(),
            data_only: true,
            managed: state.managed.clone(),
            hides_history: state.hides_history,
        };
        let config = runtime.current_config();
        inherit_denials(self, Self::on_runtime(runtime, config, parts))
    }

    /// Whether this session works with data only
    /// (`krishiv.auth.principals.<name>.impersonationDataOnly`): client code and everything that needs
    /// `Monitor`, `Operate` or `Manage` is refused, whatever the principal's role. A session derived
    /// from a data-only one is data-only too.
    #[must_use]
    pub fn is_data_only(&self) -> bool {
        self.state.data_only
    }

    /// Whether this session is a no-paths one (WR-1): built by
    /// [`Self::new_no_paths_session_as_with_profile`] or [`Self::new_no_paths_session_with_profile`],
    /// or derived from such a session as [`Self::is_read_only`]'s are.
    #[must_use]
    pub fn is_no_paths(&self) -> bool {
        self.state.mode.no_paths()
    }

    /// Whether this session is read-only or no-paths: the sessions whose own state, client code and
    /// bookkeeping calls a server refuses (Connect's request classes).
    #[must_use]
    pub fn is_restricted(&self) -> bool {
        self.state.mode.restricted()
    }

    /// The private session one `CheckStatement` call analyzes in (ADR 0077 §4.1): built as the server
    /// builds a user's, but for the calling service and under the check's own `policy`.
    pub(crate) fn new_check_session(
        &self,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        self.session_as(principal, policy, profile, SessionMode::Check, false)
    }

    /// Whether an app acts for this session's principal (DP-E2): such a session reads and writes
    /// rows, and changes no catalog object, grant, managed setting or table schema.
    #[must_use]
    pub fn is_app(&self) -> bool {
        self.state.principal.acting_app.is_some()
    }

    /// A session of `principal` under `policy`, at least as restricted as this one and as `asked` and
    /// `data_only` say. The data-only wrapper goes on first and the mode's on top of it.
    fn session_as(
        &self,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
        profile: krishiv_plan::analyzer::SparkProfile,
        asked: SessionMode,
        data_only: bool,
    ) -> Self {
        let state = &self.state;
        // A session derived from an app's stays the app's, whoever it is for.
        let principal = match (&principal.acting_app, &state.principal.acting_app) {
            (None, Some(app)) => principal.with_acting_app(app.clone()),
            _ => principal,
        };
        let data_only = data_only || state.data_only;
        let policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy> = if data_only {
            Arc::new(crate::ReadOnlyPolicy::for_data_only_session(policy))
        } else {
            policy
        };
        let (mode, policy, managed): (_, Arc<dyn krishiv_plan::analyzer::AccessPolicy>, _) =
            // A check analyzes and never runs, under the check's own policy (ADR 0077); what is
            // derived from its session stays a check.
            if asked == SessionMode::Check || state.mode == SessionMode::Check {
                (SessionMode::Check, policy, None)
            } else if asked.reads_only() || state.mode.reads_only() {
                let policy = Arc::new(crate::ReadOnlyPolicy::for_session(policy));
                let mode = if asked.builtins_only() {
                    SessionMode::ReadOnlyBuiltins
                } else {
                    self.read_only_mode()
                };
                (mode, policy, None)
            } else if asked.restricted() || state.mode.restricted() {
                let managed = Arc::new(crate::grants::ManagedDirs);
                let policy = Arc::new(crate::ReadOnlyPolicy::for_no_paths_session(
                    policy,
                    Arc::clone(&managed),
                ));
                let mode = if asked.builtins_only() {
                    SessionMode::NoPathsBuiltins
                } else {
                    self.no_paths_mode()
                };
                (mode, policy, Some(managed))
            } else {
                (SessionMode::Full, policy, None)
            };
        let runtime = Arc::clone(&state.runtime);
        let parts = SessionParts {
            profile,
            policy: crate::access::app_policy(&principal, policy),
            principal: Arc::new(principal),
            // The base session's grants policy is its own principal's: never the caller's. Without
            // one, the grant statements are refused and nothing created gets an owner (the admins'
            // until granted), which fails closed.
            grants: None,
            functions: state.base_functions.clone(),
            admission: Some(Arc::clone(&state.admission)),
            check: (mode == SessionMode::Check).then(Arc::default),
            mode,
            data_only,
            managed,
            // `policy` is the caller's own, not this session's.
            hides_history: false,
        };
        let config = runtime.current_config();
        Self::on_runtime(runtime, config, parts)
    }

    /// A clean session of `principal` over the catalog entries of `store`, not the runtime's: what a
    /// pipeline deploy analyses its members in (M4 design §3.2). It holds the runtime's configuration and
    /// nothing of this session: no temporary view, variable, session function or changed key. A path this
    /// session may not read stays denied in it.
    pub(crate) fn deploy_session(
        &self,
        store: Arc<crate::store::InMemoryCatalogStore>,
        principal: krishiv_common::principal::Principal,
        policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
    ) -> Self {
        let state = &self.state;
        let runtime = Arc::clone(&state.runtime);
        let parts = SessionParts {
            profile: state.profile,
            principal: Arc::new(principal),
            policy,
            grants: None,
            functions: state.base_functions.clone(),
            admission: Some(Arc::clone(&state.admission)),
            mode: state.mode,
            check: state.check.clone(),
            // Every caller passes a policy over this session's, which holds the data-only wrapper.
            data_only: state.data_only,
            managed: state.managed.clone(),
            // A restriction of this session stays: a deploy of a read-only copy reads no history.
            hides_history: state.hides_history,
        };
        let config = runtime.current_config();
        let mut session = inherit_denials(self, Self::on_store(runtime, store, config, parts));
        session.keep_stored_views = self.keep_stored_views;
        session
    }

    /// A new session on the same runtime that starts as a copy of this one
    /// (Spark Connect's `CloneSession`, Spark's `SparkSession.cloneSession`):
    /// the same principal, access policy and profile, and copies of the
    /// configuration, temporary tables and views, temporary functions (SQL
    /// bodied and Python), variables, current catalog, namespace and path.
    /// Later changes to either session do not reach the other, except Rust
    /// UDFs (`register_udf`): the two sessions share those registrations (a
    /// recorded difference, design P3-T011a §3.11).
    /// Not copied: cached relations (`CACHE TABLE`, `DataFrame.cache`),
    /// running queries and the results of SQL scripts; the copy has a
    /// session id of its own. `RESET` in the copy restores the runtime's
    /// configuration, without the options this session's builder added, as
    /// Spark's `cloneSession` gives the clone no initial session options.
    /// With `krishiv.session.memoryLimit` (fixed when a session is built)
    /// the copy gets a memory pool of its own with the same limit.
    ///
    /// The copy is not atomic against statements running concurrently on
    /// this session: each piece (configuration, temporary tables and views,
    /// functions, variables, registered connectors) is copied consistently on its own, but a
    /// concurrent DDL statement may land in some pieces and not others.
    /// Callers that need one snapshot serialise the session's statements
    /// around the call (the Connect server's `CloneSession` must do so).
    ///
    /// ```
    /// let s = krishiv_session::Session::new()?;
    /// futures::executor::block_on(s.sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS x"))?;
    /// s.conf().set("my.app.flag", "on")?;
    /// let c = s.clone_session()?;
    /// assert_eq!(c.conf().get("my.app.flag").as_deref(), Some("on"));
    /// futures::executor::block_on(futures::executor::block_on(c.sql("SELECT x FROM v"))?.collect())?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` when this session is closed.
    pub fn clone_session(&self) -> Result<Self, KrishivError> {
        self.copied(false)
    }

    /// Has `host` run the user code of this session's temporary tables and views from here on: what a
    /// copy of a session ([`Self::clone_session`]) needs when the sources it copied run on something the
    /// first session owns and may end before the copy. Each source decides whether it knows `host`
    /// ([`PartitionedSource::for_host`](crate::PartitionedSource::for_host)); one that does not stays as
    /// it is. Global temporary views are shared between sessions and stay too.
    pub fn rebind_sources(&self, host: &dyn std::any::Any) {
        self.state.catalog.rebind_sources(host);
    }

    /// A copy of this session that only reads (the data assistant's session): [`Self::clone_session`]
    /// in the mode of [`Self::new_read_only_session_with_profile`]. It sees this session's temporary
    /// tables and views, SQL functions, variables, settings and current namespace as they are now, for
    /// the same principal under the same policy. It runs only statements that read, and `USE`. Nothing
    /// it runs changes this session.
    ///
    /// No statement reads a path. That includes a copied view whose text names one; a view made by
    /// `CREATE TEMPORARY VIEW .. USING .. OPTIONS (path ..)` reads the files it was registered with.
    ///
    /// `${name}` in a statement stays as written (`spark.sql.variable.substitute` is false in the copy
    /// alone): whoever writes the statements could otherwise read this process's environment with
    /// `${env:NAME}`. This is a setting of the copy, not of the read-only mode: a session made from the
    /// copy with [`Self::new_session`] starts from the default settings and substitutes again.
    ///
    /// User code does not come along: the copy has no Rust UDF, no Python UDF or table function and no
    /// Python runtime, so a query, or a copied view, that calls one fails. Code the embedder gave the
    /// engine stays and runs in the copy: functions in the function registry, and temporary tables made
    /// with [`Self::register_batch_source`]. A copied view over a client's data source
    /// ([`Self::put_source_provider`]) is refused. A copied view of an observed frame does not complete this
    /// session's [`Observation`](crate::Observation).
    ///
    /// The query history, `system.queries`, is refused, by name and through a view: it holds the texts of
    /// the statements this session ran. A caller that wants the copy's reader to have one passes that
    /// text itself. This too is the copy's alone: a session made from the copy with a policy of its own
    /// ([`Self::new_session_as`]) reads the history if that policy allows it.
    /// `input_file_name()` over a registered view does give the full path of the file.
    ///
    /// Nor does the user token of the session's latest request ([`Self::set_inbound_credential`]): a
    /// `delegated` catalog refuses the copy until its caller sets one, as for [`Self::clone_session`].
    ///
    /// The copy of a session that runs built-ins only also runs built-ins only.
    ///
    /// The caller must not run other statements on this session during the copy: like
    /// [`Self::clone_session`] it is not atomic, and a statement that runs at the same time may be in
    /// the copy only in part.
    ///
    /// ```
    /// use futures::executor::block_on;
    /// let s = krishiv_session::Session::new()?;
    /// block_on(s.sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS x"))?;
    /// let c = s.clone_read_only()?;
    /// block_on(block_on(c.sql("SELECT x FROM v"))?.collect())?;
    /// assert!(block_on(c.sql("DROP VIEW v")).is_err());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` when this session is closed.
    pub fn clone_read_only(&self) -> Result<Self, KrishivError> {
        self.copied(true)
    }

    /// Lowers this session's `krishiv.query.maxScanBytes` to `bytes`, and returns the limit that now
    /// holds: the session's own where that is lower. It never raises a limit or removes one, so a
    /// session that refuses to change settings, such as [`Self::clone_read_only`]'s, takes it too.
    /// `0` counts as 1 byte: here it does not mean "no limit". Queries that already run keep theirs.
    ///
    /// ```
    /// let s = krishiv_session::Session::new()?.clone_read_only()?;
    /// assert_eq!(s.lower_scan_limit(2000)?, 2000);
    /// assert_eq!(s.lower_scan_limit(3000)?, 2000);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` when this session is closed.
    pub fn lower_scan_limit(&self, bytes: u64) -> Result<u64, KrishivError> {
        self.check_open()?;
        let mut limit = bytes.max(1);
        self.state.conf.update(|c| {
            if let Some(ConfigValue::Size(own)) = c.get(&QUERY_MAX_SCAN_BYTES)
                && *own > 0
            {
                limit = limit.min(*own);
            }
            c.set(QUERY_MAX_SCAN_BYTES.key, &format!("{limit}b"))
                .map(drop)
        })?;
        Ok(limit)
    }

    /// The copy of [`Self::clone_session`], or with `read_only` of [`Self::clone_read_only`].
    fn copied(&self, read_only: bool) -> Result<Self, KrishivError> {
        self.check_open()?;
        let state = &self.state;
        let mut parts = SessionParts {
            profile: state.profile,
            principal: Arc::clone(&state.principal),
            policy: Arc::clone(&state.policy),
            grants: state.grants.clone(),
            functions: state.base_functions.clone(),
            admission: Some(Arc::clone(&state.admission)),
            mode: state.mode,
            data_only: state.data_only,
            managed: state.managed.clone(),
            check: state.check.clone(),
            hides_history: state.hides_history,
        };
        // A copy of such a copy keeps its policy: wrapping it again adds nothing. Another session that
        // only reads (the MCP server's) shows its own history, so it is wrapped too.
        if read_only && !(state.mode.reads_only() && state.hides_history) {
            parts.policy = Arc::new(crate::ReadOnlyPolicy::for_copy(parts.policy));
            parts.hides_history = true;
            parts.mode = self.read_only_mode();
            parts.managed = None;
        }
        let python_runtime = if read_only {
            None
        } else {
            state
                .python_runtime
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        };
        let sql_functions = state.sql_functions.copy();
        let catalog = state.catalog.copy();
        let conf = state.conf.copy_onto(&state.runtime.current_config());
        if read_only {
            conf.update(|c| c.set("spark.sql.variable.substitute", "false").map(drop))?;
        }
        let seed = Seed {
            conf,
            catalog,
            variables: state.variables.copy(),
            // Shared, not copied: the SDK's library has no copy (a public
            // surface), and Connect clients cannot register Rust UDFs.
            udfs: if read_only {
                Arc::new(UdfLibrary::new())
            } else {
                Arc::clone(&state.udfs)
            },
            python_udfs: if read_only {
                crate::python_udfs::PythonUdfLibrary::new()
            } else {
                state.python_udfs.copy()
            },
            // WebAssembly and JavaScript functions are user code too.
            wasm_udfs: if read_only {
                crate::wasm_udfs::WasmUdfLibrary::default()
            } else {
                state.wasm_udfs.copy()
            },
            python_runtime,
            sql_functions,
            // Shared: the copied memory tables hold their leases in this
            // store, and the clone's tasks resolve their splits through
            // its own (content-addressed and owner-counted, so sharing is
            // invisible otherwise).
            relations: Arc::clone(&state.relations),
            // Copied: a copied view that reads through a connector reads in the clone too, and a
            // connector registered on one session later is not seen by the other.
            connectors: state.connectors.copy(),
            // Read after the copies: the ids the copied functions, views
            // and DataFrame plans carry are all below these, so the clone
            // never hands out one of them again.
            plan_ids: state.plan_ids.load(Ordering::Acquire),
            sql_sources: state.sql_sources.load(Ordering::Acquire),
            // Relative paths of copied views resolve as they do in the
            // source, wherever the process is now.
            cwd: Some(state.cwd.clone()),
        };
        // A `close` that ran while the copy was made wins: no live clone of
        // a closed session.
        self.check_open()?;
        Ok(inherit_denials(
            self,
            Self::seeded(Arc::clone(&state.runtime), parts, seed),
        ))
    }

    /// The runtime this session runs on.
    #[must_use]
    pub fn runtime(&self) -> &Arc<EngineRuntime> {
        &self.state.runtime
    }

    /// Closes the session (Spark Connect's `ReleaseSession`): its running
    /// queries are cancelled, so their streams end with
    /// `OPERATION_CANCELED`, and it takes no new statement
    /// (`INVALID_HANDLE.SESSION_CLOSED`). Dropping a session's handles does
    /// not cancel anything: an open result stream keeps its session alive.
    /// Statements it is still analyzing or planning end too. Returns the
    /// number of queries and statements it ended; closing again is a no-op.
    ///
    /// ```
    /// let s = krishiv_session::Session::new()?;
    /// s.close();
    /// let e = futures::executor::block_on(s.sql("SELECT 1")).unwrap_err();
    /// assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn close(&self) -> usize {
        if self.state.closed.swap(true, Ordering::AcqRel) {
            return 0;
        }
        self.state.grant.end();
        // The streaming queries first: they read the caches and stores that go next.
        #[cfg(feature = "streaming")]
        self.state
            .streams
            .close(crate::stream::close_timeout(&self.state));
        // The session's cached relations go with it: their memory, and the
        // spill scopes of those on disk (once no cancelled query reads them).
        self.state.cache.close();
        // Under the runtime's registry lock: a query reserved before this ends
        // as cancelled when it attaches, one reserved after it is refused there
        // (`EngineRuntime::attach`), so none slips between the flag and the
        // cancellation.
        let n = self
            .state
            .runtime
            .cancel_session(self.state.number, crate::CancelReason::ClientGone);
        self.state.runtime.sessions.retire(self.state.number, || {
            crate::sessions::SessionRow::of(
                &self.state,
                Some(crate::sessions::End::Closed("release_session")),
                0,
            )
        });
        n
    }

    /// Says which front end opened this session and what its client reported
    /// (`system.sessions.transport`, `client_type`, `client_user_id`,
    /// `server_session_id`). The first non-empty client type and user id are
    /// kept. All of it is client-asserted: shown, never used as an identity.
    pub fn set_client_info(
        &self,
        transport: crate::Transport,
        client_type: Option<&str>,
        client_user_id: Option<&str>,
        server_session_id: Option<&str>,
    ) {
        let a = &self.state.activity;
        a.set_transport(transport);
        a.set_client(client_type, client_user_id, server_session_id);
        a.touch();
    }

    /// The idle timeout `system.sessions.idle_timeout_ms` shows for this
    /// session (`None`: the server default). The sweep that enforces it is the
    /// server's, through [`EngineRuntime::expire_session`].
    pub fn set_idle_timeout_ms(&self, ms: Option<i64>) {
        self.state.activity.set_idle_timeout_ms(ms);
    }

    /// The session's id: a UUIDv7 minted when it was made, the id
    /// `system.queries` and traces carry (Spark Connect's server-side
    /// session id).
    #[must_use]
    pub fn id(&self) -> &str {
        self.state.queries.session_id()
    }

    /// The Spark release line the session behaves as
    /// ([`SessionBuilder::profile`](crate::SessionBuilder::profile)); Spark
    /// Connect's `AnalyzePlan.spark_version` answers from it.
    ///
    /// ```
    /// use krishiv_plan::analyzer::SparkProfile;
    /// let s = krishiv_session::Session::builder().profile(SparkProfile::V4_1).build()?;
    /// assert_eq!(s.spark_profile(), SparkProfile::V4_1);
    /// assert_eq!(s.new_session().spark_profile(), SparkProfile::V4_1);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn spark_profile(&self) -> krishiv_plan::analyzer::SparkProfile {
        self.state.profile
    }

    /// Whether [`Self::close`] ran.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.state.closed.load(Ordering::Acquire)
    }

    /// The number of this session's queries that are running (registered
    /// on the runtime and not yet ended).
    #[must_use]
    pub fn running_queries(&self) -> usize {
        self.state.runtime.running_in_session(self.state.number)
    }

    /// The number of this session's queries that wait for admission.
    #[must_use]
    pub fn queued_queries(&self) -> usize {
        self.state.runtime.work.queued_in(self.state.number)
    }

    /// The error a closed session answers with.
    pub(crate) fn closed_error(&self) -> KrishivError {
        krishiv_common::error::InvalidHandleSessionClosed {
            handle: self.state.queries.session_id().to_owned(),
        }
        .into()
    }

    /// `INVALID_HANDLE.SESSION_CLOSED` once [`Self::close`] ran.
    pub(crate) fn check_open(&self) -> Result<(), KrishivError> {
        if self.state.closed.load(Ordering::Acquire) {
            return Err(self.closed_error());
        }
        self.state.activity.touch();
        Ok(())
    }

    /// As [`Self::sql`], with per-statement options: an operation id names
    /// the queries the statement and its DataFrame's actions run
    /// (`system.queries.query_id`), as Spark Connect's `operation_id` does.
    ///
    /// ```
    /// use krishiv_session::{QueryOptions, Session};
    /// let s = Session::new()?;
    /// let id = "00112233-4455-6677-8899-aabbccddeeff";
    /// let df = futures::executor::block_on(s.sql_with("SELECT 1", QueryOptions::new().operation_id(id)))?;
    /// futures::executor::block_on(df.collect())?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::sql`]; `INVALID_HANDLE.FORMAT` for an operation id that is
    /// not a UUID; `INVALID_HANDLE.OPERATION_ALREADY_EXISTS` while another
    /// statement of this session holds the id (its DataFrame or a result
    /// stream of it is alive); `INVALID_HANDLE.OPERATION_ABANDONED` within
    /// 30 minutes of the id's last use ([`crate::QueryOptions::operation_id`]).
    pub async fn sql_with(
        &self,
        query: &str,
        options: crate::QueryOptions,
    ) -> Result<DataFrame, KrishivError> {
        self.with_options(options)?.sql(query).await
    }

    /// [`Self::sql`] as a boxed future. An `async fn` is compiled into every crate that awaits it, and this
    /// one carries every statement the session runs (about a megabyte of code a copy); the boxed future is
    /// compiled once, here. A crate that ships beside others in one binary (the Python extension links the
    /// console, Spark Connect and its own calls) awaits this one.
    ///
    /// # Errors
    /// As [`Self::sql`].
    #[inline(never)]
    pub fn sql_boxed<'a>(
        &'a self,
        query: &'a str,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<DataFrame, KrishivError>> {
        Box::pin(self.sql(query))
    }

    /// [`Self::sql_boxed`] for text that [`Self::bind_sql_columns`] already substituted `${name}`
    /// in: substitution is not idempotent (`${a}{b}` with `a` = `$`), so it is not applied again.
    ///
    /// # Errors
    /// As [`Self::sql`].
    #[cfg(feature = "unstable-ir")]
    #[inline(never)]
    pub fn sql_substituted_boxed<'a>(
        &'a self,
        query: &'a str,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<DataFrame, KrishivError>> {
        Box::pin(async move {
            self.sql_kind_with(query, super::Substitution::Done)
                .await
                .map(|(df, _)| df)
        })
    }

    /// [`Self::sql_with`] as a boxed future, compiled once in this crate ([`Self::sql_boxed`]).
    ///
    /// # Errors
    /// As [`Self::sql_with`].
    #[inline(never)]
    pub fn sql_with_boxed<'a>(
        &'a self,
        query: &'a str,
        options: crate::QueryOptions,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<DataFrame, KrishivError>> {
        Box::pin(self.sql_with(query, options))
    }

    /// Runs `query` as [`Self::sql`] does and says what it was: a lazy query, or a command (any
    /// statement other than a query, which `sql` runs at once, as Spark's eager `Command`s).
    ///
    /// Spark Connect's `SqlCommand` needs the difference: a command's result is returned to the
    /// client as a local relation, a query's as the `SQL` relation to send again.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// use krishiv_session::SqlOutcome;
    /// let q = futures::executor::block_on(session.sql_command("SELECT 1"))?;
    /// assert!(matches!(q, SqlOutcome::Query(_)));
    /// let c = futures::executor::block_on(session.sql_command("SET a.b = 1"))?;
    /// assert!(matches!(c, SqlOutcome::Command(_)));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::sql`].
    #[cfg(feature = "unstable-ir")]
    pub async fn sql_command(&self, query: &str) -> Result<crate::SqlOutcome, KrishivError> {
        Ok(match self.sql_kind(query).await? {
            (df, false) => crate::SqlOutcome::Query(df),
            (df, true) => crate::SqlOutcome::Command(df),
        })
    }

    /// As [`Self::sql_command`], with per-statement options (as [`Self::sql_with`]).
    ///
    /// # Errors
    /// As [`Self::sql_with`].
    #[cfg(feature = "unstable-ir")]
    pub async fn sql_command_with(
        &self,
        query: &str,
        options: crate::QueryOptions,
    ) -> Result<crate::SqlOutcome, KrishivError> {
        self.with_options(options)?.sql_command(query).await
    }

    /// [`Self::sql_command_with`] as a boxed future, compiled once in this crate ([`Self::sql_boxed`]).
    ///
    /// # Errors
    /// As [`Self::sql_command_with`].
    #[cfg(feature = "unstable-ir")]
    #[inline(never)]
    pub fn sql_command_with_boxed<'a>(
        &'a self,
        query: &'a str,
        options: crate::QueryOptions,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<crate::SqlOutcome, KrishivError>> {
        Box::pin(self.sql_command_with(query, options))
    }

    /// The rows the statement run under the caller operation id `operation`
    /// ([`crate::QueryOptions::operation_id`]) wrote to files: the sum of `system.queries.rows_written`
    /// over this session's rows of that id, `0` when it wrote none or its rows are no longer
    /// remembered. Spark reports no count for an `INSERT`; a Flight SQL update answers with this one.
    #[cfg(feature = "unstable-ir")]
    pub fn rows_written(&self, operation: &str) -> i64 {
        self.state.queries.rows_written(operation)
    }

    /// [`Self::sql_command_with`] of `query` with its parameter markers bound to `args`
    /// ([`Self::bind_sql_args`]; Spark Connect's parameterised `SqlCommand`). `${name}` is
    /// substituted once, before the binding, as Spark's parser does.
    ///
    /// # Errors
    /// As [`Self::bind_sql_args`] and [`Self::sql_command_with`].
    #[cfg(feature = "unstable-ir")]
    pub async fn sql_command_bound(
        &self,
        query: &str,
        args: &krishiv_plan::SqlArgs,
        options: crate::QueryOptions,
    ) -> Result<crate::SqlOutcome, KrishivError> {
        let bound = self.bind_sql_args(query, args)?;
        let session = self.with_options(options)?;
        let ran = session.sql_ran(&bound, false, super::Substitution::Done);
        Ok(match ran.await?.into_frame()? {
            (df, false) => crate::SqlOutcome::Query(df),
            (df, true) => crate::SqlOutcome::Command(df),
        })
    }

    /// A handle for one host request: it holds the operation id of `options` (when there is one)
    /// for as long as it or a frame made through it lives, and every statement run through it is
    /// recorded under that id. A host that runs a statement and then makes its frame uses one
    /// handle for both, because an id can be taken only once.
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` when the session is closed, and the `INVALID_HANDLE` errors
    /// of an operation id that is malformed or already used.
    #[doc(hidden)]
    pub fn for_request(&self, options: crate::QueryOptions) -> Result<Session, KrishivError> {
        self.with_options(options)
    }

    /// A handle of this session whose queries carry the request tags `tags` (Spark Connect's
    /// `addTag`: [`crate::QueryOptions::tags`], cancelled together by [`Session::interrupt_tag`]).
    /// Every frame made through the handle keeps them for its actions.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let tagged = s.with_request_tags(["etl"])?;
    /// assert!(s.interrupt_tag("etl").is_empty());
    /// # let _ = tagged;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` when the session is closed.
    pub fn with_request_tags<I, T>(&self, tags: I) -> Result<Session, KrishivError>
    where
        I: IntoIterator<Item = T>,
        T: AsRef<str>,
    {
        self.with_options(crate::QueryOptions::new().tags(tags))
    }

    /// Whether `query` is a command (anything but a query), by parsing it alone: nothing is
    /// analyzed, authorized, run or recorded. Text that does not parse is not a command; its error
    /// comes from the call that runs it. For the Connect server, which must bind a statement's
    /// DataFrame references before a command runs.
    #[doc(hidden)]
    #[cfg(feature = "unstable-ir")]
    pub async fn is_command_text(&self, query: &str) -> bool {
        let mut env = self.query_env();
        let Ok(query) = self.substituted(query) else {
            return false;
        };
        let Ok(resolved) = self.identifier_clauses_into(&query, &mut env).await else {
            return false;
        };
        krishiv_sql::parse_statement(&resolved, &env.parser)
            .is_ok_and(|s| !matches!(s, krishiv_sql::ast::Statement::Query(_)))
    }

    /// `query` if it is a query, analyzed under `options` (as [`Self::sql_command_with`]) and not
    /// run; a statement that is not a query is neither authorized nor run and gives its class
    /// ([`SqlQuery::NotAQuery`]). One call, so `${...}` substitution, which reads the session's
    /// conf, is applied once: the text cannot change kind between a check and a run (Arrow Flight
    /// SQL, P3-T101 note §2, v4 review M1). A refused statement records no `system.queries` row:
    /// nothing ran.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// use krishiv_session::{QueryOptions, SqlQuery, StatementClass};
    /// let q = futures::executor::block_on(session.sql_query_with("SELECT 1", QueryOptions::default()))?;
    /// assert!(matches!(q, SqlQuery::Query(_)));
    /// let c = futures::executor::block_on(session.sql_query_with("SET a.b = 1", QueryOptions::default()))?;
    /// assert!(matches!(c, SqlQuery::NotAQuery(StatementClass::Session)));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::sql_with`] (parse, analysis, access errors of a query).
    #[cfg(feature = "unstable-ir")]
    pub async fn sql_query_with(
        &self,
        query: &str,
        options: crate::QueryOptions,
    ) -> Result<SqlQuery, KrishivError> {
        Ok(
            match self
                .with_options(options)?
                .sql_ran(query, true, super::Substitution::Due)
                .await?
            {
                super::Ran::Frame(df, _) => SqlQuery::Query(df),
                super::Ran::NotAQuery(class) => SqlQuery::NotAQuery(class),
            },
        )
    }

    /// A handle of this session that runs its queries under `options` (the
    /// operation id taken now, held while the handle or a clone lives).
    pub(crate) fn with_options(
        &self,
        options: crate::QueryOptions,
    ) -> Result<Session, KrishivError> {
        self.check_open()?;
        let operation = match options.operation_id {
            None => self.operation.clone(),
            Some(text) => {
                let id = crate::QueryId::parse(&text)?;
                let taken = self
                    .state
                    .queries
                    .operations()
                    .take(id, crate::system::now_ms())?;
                Some(Arc::new(taken))
            }
        };
        // A request's trace parses once: a valid `traceparent` carries its bounded baggage.
        let parsed = options.inbound_trace.map(|(tp, baggage)| {
            let parent = tp
                .as_deref()
                .and_then(crate::trace_context::parse_remote_parent)
                .map(Arc::new);
            let bag = match (&parent, baggage.as_deref()) {
                (Some(_), Some(b)) => crate::trace_context::parse_baggage(b),
                _ => Vec::new(),
            };
            (parent, bag)
        });
        let (inbound_trace, inbound_baggage) = match parsed {
            Some((parent, bag)) => (Some(parent), Arc::from(bag)),
            None => (None, Arc::from([])),
        };
        let handle = Session {
            state: Arc::clone(&self.state),
            locals: Arc::clone(&self.locals),
            operation,
            deadline: options.deadline.or(self.deadline),
            query_start: options.query_start_micros.or(self.query_start),
            drain_exempt: options.drain_exempt || self.drain_exempt,
            unlisted: options.unlisted || self.unlisted,
            keep_stored_views: self.keep_stored_views,
            write_open: self.write_open,
            request_tags: options.request_tags.into(),
            // A handle made from a tagged one (a nested statement, a definer view) books as it does.
            platform_tags: if options.platform_tags.is_empty() {
                self.platform_tags.clone()
            } else {
                options.platform_tags
            },
            inbound_trace,
            inbound_baggage,
            request_inbound: options
                .inbound_credential
                .map(|(method, credential)| {
                    crate::catalog_registry::Inbound::new(method, credential)
                })
                .or_else(|| self.request_inbound.clone()),
        };
        Ok(handle)
    }

    /// The operation id of the statement this handle runs, if the caller
    /// gave one.
    pub(crate) fn operation_id(&self) -> Option<&crate::QueryId> {
        self.operation.as_deref().map(crate::history::Operation::id)
    }

    /// Attaches the query reserved for row `id` to the runtime's registry,
    /// with its time limit: the shortest of `krishiv.query.maxExecutionTime`
    /// (zero is none), the statement's [`crate::QueryOptions::deadline`] and `fixed`, the limit
    /// its admission fixed (a resource group's `perQueryExecutionTimeLimit`, which the session
    /// cannot raise). A cancellation
    /// that arrived before the query's context existed is applied now.
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` when the session closed before the query was reserved.
    pub(crate) fn attach(
        &self,
        query: &Arc<krishiv_exec::QueryContext>,
        id: &str,
        config: &Config,
        fixed: Option<std::time::Duration>,
    ) -> Result<(), KrishivError> {
        let configured = config
            .get(&krishiv_common::config::QUERY_MAX_EXECUTION_TIME)
            .and_then(krishiv_common::config::ConfigValue::as_duration)
            // Zero is no limit, as unset is.
            .filter(|d| !d.is_zero());
        use crate::cancel::{
            SETTING_GROUP_TIME, SETTING_SESSION_TIME, SETTING_STATEMENT_DEADLINE, TimeLimit,
        };
        // The group's limit first: on a tie it is the one only an administrator can raise.
        let limit = [
            fixed.map(|after| TimeLimit {
                after,
                setting: SETTING_GROUP_TIME,
            }),
            self.deadline.map(|after| TimeLimit {
                after,
                setting: SETTING_STATEMENT_DEADLINE,
            }),
            configured.map(|after| TimeLimit {
                after,
                setting: SETTING_SESSION_TIME,
            }),
        ]
        .into_iter()
        .flatten()
        .min_by_key(|l| l.after);
        let runtime = &self.state.runtime;
        match runtime.attach(query.id().0, query, limit) {
            Attached::Run => Ok(()),
            Attached::Closed => Err(self.closed_error()),
            Attached::Cancelled(reason) => {
                crate::cancel::apply(
                    query,
                    reason,
                    None,
                    &runtime.history,
                    self.state.queries.session_id(),
                    id,
                );
                Ok(())
            }
        }
    }

    /// Cancels the running query `id` of this session (Spark Connect's
    /// `Interrupt` by operation id; a SQL script is one such query, ended between its statements
    /// too): its stream ends with
    /// `OPERATION_CANCELED` at its next batch boundary (a query whose
    /// execution has not begun fails as it begins), and
    /// `system.queries.cancel_reason` shows `user`. A statement named `id`
    /// that is still being analyzed or planned ends with `OPERATION_CANCELED`
    /// before its query exists. Whether a running query or statement was
    /// cancelled: `false` for an unknown id, one that ended or one of another
    /// session.
    ///
    /// ```
    /// let s = krishiv_session::Session::new()?;
    /// let id = krishiv_session::QueryId::parse("00112233-4455-6677-8899-aabbccddeeff")?;
    /// assert!(!s.cancel(&id));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn cancel(&self, id: &crate::QueryId) -> bool {
        let number = self.state.number;
        !self
            .state
            .runtime
            .cancel_where(crate::CancelReason::User, |s, q| {
                s == number && q == id.as_str()
            })
            .is_empty()
    }

    /// Cancels every running query of this session (Spark Connect's
    /// `Interrupt` of type `ALL`) and returns their ids. Every action of the
    /// session still being analyzed or planned ends too, including ones that
    /// run no query (`schema`, `explain`, `estimate`); those the caller gave
    /// no operation id are ended but not listed.
    pub fn interrupt_all(&self) -> Vec<crate::QueryId> {
        let number = self.state.number;
        self.state
            .runtime
            .cancel_where(crate::CancelReason::User, |s, _| s == number)
    }

    /// Cancels every running query of this session that carries the request tag `tag`
    /// (Spark Connect's `Interrupt` of type `TAG`; [`crate::QueryOptions::tags`]) and returns
    /// their ids. The match is exact: `a` does not match `ab` or `a=1`, and the session's own
    /// tags ([`Session::set_tag`]) never match, as a Connect client cannot see them. Nothing
    /// matched is an empty list. The queries end with `OPERATION_CANCELED`.
    pub fn interrupt_tag(&self, tag: &str) -> Vec<crate::QueryId> {
        let number = self.state.number;
        self.state
            .runtime
            .cancel_tagged(crate::CancelReason::User, |s, t| {
                s == number && t.request_tags.iter().any(|r| &**r == tag)
            })
    }
}

impl Session {
    /// Records a statement refused before it ran (`system.queries`), under
    /// the statement's operation id when the caller gave one.
    pub(crate) fn record_refused(
        &self,
        text: Option<&str>,
        class: Option<&'static str>,
        error: &KrishivError,
    ) -> String {
        let policy = crate::system::TextPolicy::from_config(&self.state.conf.snapshot());
        let id = self
            .state
            .queries
            .record_refused(policy, text, class, error, self.asked());
        self.state.queries.add_request_tags(&id, &self.request_tags);
        super::ran::refused_in_script_statement(&id);
        id
    }
}

/// The state a new session starts from: empty for a new session, copies of
/// another's for a clone ([`Session::clone_session`]).
struct Seed {
    conf: ConfStore,
    catalog: SessionCatalog,
    variables: SessionVariables,
    udfs: Arc<UdfLibrary>,
    python_udfs: crate::python_udfs::PythonUdfLibrary,
    wasm_udfs: crate::wasm_udfs::WasmUdfLibrary,
    python_runtime: Option<Arc<dyn krishiv_exec::python_eval::UdfRuntime>>,
    sql_functions: SqlFunctions,
    relations: Arc<RelationStore>,
    /// The connectors written against `krishiv-connector-sdk` the session starts with.
    connectors: krishiv_exec::connector::ConnectorRegistry,
    /// The first DataFrame plan id the session hands out.
    plan_ids: i64,
    /// The first SQL source id the session hands out.
    sql_sources: u32,
    /// The working directory relative paths resolve against; `None` takes
    /// the process's.
    cwd: Option<String>,
}

/// `to`, counting its denials where `from` counts them (`new_session` and `clone_session` keep
/// the principal, so they keep the server's denial counter too).
fn inherit_denials(from: &Session, to: Session) -> Session {
    if let Some((counts, surface)) = from.state.denials.get() {
        to.count_denials(Arc::clone(counts), *surface);
    }
    to
}

#[cfg(test)]
mod tests {
    use krishiv_exec::{ExecConfig, QueryContext, QueryId, WorkloadClass};

    use super::*;

    /// A cancel that arrives after a query's row exists and before its
    /// context does is applied as the context attaches: the query fails at
    /// once with the reason's error, and its row names the reason.
    #[test]
    fn a_cancel_before_the_context_fails_the_query_at_once() {
        let s = Session::new().unwrap();
        let id = s
            .state
            .queries
            .begin_as(
                crate::system::TextPolicy::default(),
                Some("q"),
                None,
                crate::system::Asked::default(),
            )
            .unwrap();
        let runtime = &s.state.runtime;
        let index = runtime.reserve(s.state.number, s.state.queries.session_id(), &id);
        let ids = runtime.cancel_where(crate::CancelReason::User, |_, q| q == id);
        assert_eq!(ids.len(), 1);
        let query = QueryContext::new(
            QueryId(index),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            s.state.memory.child("q", None),
        );
        s.attach(&query, &id, &Config::new(), None).unwrap();
        assert_eq!(
            query.check_cancelled().unwrap_err().error_class().name(),
            "OPERATION_CANCELED"
        );
        let row = s
            .state
            .queries
            .snapshot(false)
            .into_iter()
            .find(|r| r.id == id)
            .unwrap();
        assert_eq!(row.cancel_reason, Some("user"));
        // A session ended before the context attaches: the query ends with the reason the
        // session was ended for, and one reserved after that is refused.
        for (killed, class) in [
            (false, "OPERATION_CANCELED"),
            (true, "KRISHIV_QUERY_KILLED"),
        ] {
            let s = s.new_session();
            let begin = |name: &str| {
                s.state
                    .queries
                    .begin_as(
                        crate::system::TextPolicy::default(),
                        Some(name),
                        None,
                        crate::system::Asked::default(),
                    )
                    .unwrap()
            };
            let reserve = |id: &str| {
                let index = runtime.reserve(s.state.number, s.state.queries.session_id(), id);
                QueryContext::new(
                    QueryId(index),
                    WorkloadClass::Interactive,
                    ExecConfig::default(),
                    s.state.memory.child("late", None),
                )
            };
            let (starting, late) = (begin("starting"), begin("late"));
            let query = reserve(&starting);
            if killed {
                let n = runtime.kill_session(s.id(), crate::CancelReason::Admin);
                assert_eq!(n, Some(1));
            } else {
                assert_eq!(s.close(), 1);
            }
            s.attach(&query, &starting, &Config::new(), None).unwrap();
            assert_eq!(
                query.check_cancelled().unwrap_err().error_class().name(),
                class
            );
            let query = reserve(&late);
            let e = s.attach(&query, &late, &Config::new(), None).unwrap_err();
            assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");
        }
    }

    /// Recorded difference (design P3-T011a §3.11): the Rust UDF library is
    /// shared with the clone, not copied, so a `register_udf` on either side
    /// after the clone reaches the other. A copy needs a `krishiv-udf-sdk`
    /// surface; this test changes on purpose when that lands.
    #[test]
    fn a_clone_shares_the_rust_udf_library() {
        let s = Session::new().unwrap();
        let c = s.clone_session().unwrap();
        assert!(Arc::ptr_eq(&s.state.udfs, &c.state.udfs));
    }

    /// The clone's id counters start where the source's are: SQL source ids
    /// and plan ids it hands out never repeat one a copied function or view
    /// carries.
    #[test]
    fn a_clone_continues_the_source_id_counters() {
        let s = Session::new().unwrap();
        for _ in 0..5 {
            let _ = s.next_plan_id();
        }
        futures::executor::block_on(
            s.sql("CREATE TEMPORARY FUNCTION f(x INT) RETURNS INT RETURN x"),
        )
        .unwrap();
        let c = s.clone_session().unwrap();
        assert_eq!(
            c.state.plan_ids.load(Ordering::Relaxed),
            s.state.plan_ids.load(Ordering::Relaxed)
        );
        assert_eq!(
            c.state.sql_sources.load(Ordering::Relaxed),
            s.state.sql_sources.load(Ordering::Relaxed)
        );
        assert!(c.state.sql_sources.load(Ordering::Relaxed) > 1);
    }
}
