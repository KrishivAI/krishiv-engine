// SPDX-License-Identifier: Apache-2.0
//! The session's per-query environment, parser options and statement-context helpers.

use super::*;
#[cfg(feature = "delta")]
use krishiv_common::config::SQL_DEFAULT_PATH;
#[cfg(feature = "delta")]
use krishiv_common::config::{
    BINARY_OUTPUT_STYLE, IO_TEXT_SECOND_OFFSETS, LEGACY_STATISTICAL_AGGREGATE,
};

/// The parser's configs (`ParserOptions::from_conf` reads these).
pub(super) const PARSER_KEYS: [&str; 26] = [
    "spark.sql.ansi.enabled",
    "spark.sql.ansi.enforceReservedKeywords",
    "spark.sql.ansi.doubleQuotedIdentifiers",
    "spark.sql.ansi.relationPrecedence",
    "spark.sql.legacy.setopsPrecedence.enabled",
    "spark.sql.parser.escapedStringLiterals",
    "spark.sql.legacy.bangEqualsNot",
    "spark.sql.legacy.identifierClause",
    "spark.sql.legacy.interval.enabled",
    "spark.sql.legacy.consecutiveStringLiterals.enabled",
    "spark.sql.sources.bucketing.maxBuckets",
    "spark.sql.parser.singleCharacterPipeOperator.enabled",
    "spark.sql.legacy.viewSchemaBindingMode",
    "spark.sql.caseSensitive",
    "spark.sql.parser.quotedRegexColumnNames",
    "spark.sql.legacy.parser.havingWithoutGroupByAsWhere",
    "spark.sql.collation.schemaLevel.enabled",
    "spark.sql.timestampNanosTypes.enabled",
    "spark.sql.timestampType",
    "spark.sql.join.asofJoin.enabled",
    "spark.sql.timeTravel.atSyntax.enabled",
    "spark.sql.crossJoin.enabled",
    "spark.sql.operatorPipeSyntaxEnabled",
    "spark.sql.allowNamedFunctionArguments",
    "krishiv.experimental.streaming.temporalJoin.enabled",
    "krishiv.experimental.streaming.lookupJoin.enabled",
];

/// What [`Session::meaning_settings`] calls the session's Spark release (`4.2`), which is no setting: the release
/// decides the grammar too, and what functions give.
#[cfg(feature = "delta")]
const RELEASE: &str = "spark.version";

/// `KRISHIV_UNSUPPORTED_FEATURE` for a statement `Session::sql` cannot run yet.
pub(crate) fn unsupported_statement(what: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!("{what} in sessions"),
    }
    .into()
}

/// An empty redaction, for analyses with no SQL text (DataFrame errors
/// carry a DataFrame context, which needs no text).
pub(super) fn empty_redacted() -> RedactedSql {
    RedactedSql::opaque("")
}

/// An analysis error with its query context attached: the SQL span of
/// `text`, or the DataFrame operation that raised it. With no text, a
/// SQL span has no fragment to attach, so only DataFrame contexts cross.
pub(super) fn attach_analysis(e: AnalysisError, text: Option<&RedactedSql>) -> KrishivError {
    let empty;
    let redacted = match text {
        Some(t) => t,
        None => {
            empty = empty_redacted();
            &empty
        }
    };
    match e.query_context(redacted) {
        Some(PlanQueryContext::Sql {
            start,
            stop,
            fragment,
        }) if text.is_some() => e
            .error
            .with_query_context(ErrorQueryContext::sql(fragment, start, stop)),
        Some(PlanQueryContext::DataFrame { .. }) => {
            e.error.with_query_context(ErrorQueryContext::dataframe())
        }
        // A DataFrame action with no origin (e.g. an unbound `col("x")`):
        // the error still arose from a DataFrame operation.
        None if text.is_none() => e.error.with_query_context(ErrorQueryContext::dataframe()),
        _ => e.error,
    }
}

/// The parser options `config` sets, with the grammar of `profile`
/// ([`ParserOptions::for_release`]).
pub(super) fn parser_options(config: &Config, profile: SparkProfile) -> ParserOptions {
    let values = conf_values(config, &PARSER_KEYS);
    ParserOptions {
        delta_grammar: krishiv_sql::delta_grammar_on(
            cfg!(feature = "delta"),
            conf::get(config, "spark.sql.extensions").as_deref(),
        ),
        stream_relations: profile >= SparkProfile::V4_1,
        ..ParserOptions::from_conf(|k| values.get(k).map(String::as_str))
            .for_release(profile.code())
    }
}

/// The values of `keys` that are set or have a default.
pub(super) fn conf_values<'k>(config: &Config, keys: &[&'k str]) -> BTreeMap<&'k str, String> {
    keys.iter()
        .filter_map(|k| conf::get(config, k).map(|v| (*k, v)))
        .collect()
}

/// The settings that only the evaluation of an expression reads, and that change its result.
#[cfg(feature = "delta")]
const EVALUATION_KEYS: [&str; 3] = [
    LEGACY_STATISTICAL_AGGREGATE.key,
    IO_TEXT_SECOND_OFFSETS.key,
    BINARY_OUTPUT_STYLE.key,
];

#[cfg(feature = "delta")]
impl Session {
    /// The settings that say what the text of a query means, as its queries see them now: the parser's, name
    /// resolution's and those of evaluation, with the defaults of the session's Spark release and the local time
    /// zone. The SQL path, also one of `SET PATH`, is the value of `krishiv.sql.defaultPath`; the release is that of
    /// [`RELEASE`].
    pub(crate) fn meaning_settings(&self) -> BTreeMap<String, String> {
        let config = self.state.conf.effective();
        let values = conf_values(&config, &PARSER_KEYS)
            .into_iter()
            .chain(conf_values(&config, &ResolutionConf::KEYS))
            .chain(conf_values(&config, &EVALUATION_KEYS));
        let mut settings: BTreeMap<String, String> =
            values.map(|(key, value)| (key.to_owned(), value)).collect();
        let path = self.state.catalog.stored_path().unwrap_or_else(|| {
            let default = conf::get(&config, SQL_DEFAULT_PATH.key).unwrap_or_default();
            crate::sql_path::default_entries(&default)
        });
        settings.insert(
            SQL_DEFAULT_PATH.key.to_owned(),
            crate::sql_path::conf_text(&path),
        );
        settings.insert(RELEASE.to_owned(), self.state.profile.line().to_owned());
        settings
    }

    /// This session when its [`Self::meaning_settings`] are `settings`, else a copy of it where they are. The copy
    /// runs for the same request: it keeps the time limit, the trace and the user token that a
    /// [`Self::clone_session`] leaves behind.
    ///
    /// # Errors
    /// The session is closed, or this version does not know the Spark release or take one of the values.
    pub(crate) fn with_meaning_settings(
        &self,
        settings: &BTreeMap<String, String>,
    ) -> Result<Self, KrishivError> {
        if self.meaning_settings() == *settings {
            return Ok(self.clone());
        }
        // Older versions recorded no key of `EVALUATION_KEYS`: a refresh evaluated under the settings of its session,
        // and still does. A record of this version has the ones with a default, so there a missing key was not set.
        let evaluates = EVALUATION_KEYS
            .iter()
            .any(|key| settings.contains_key(*key));
        let kept = |key: &str| !evaluates && EVALUATION_KEYS.contains(&key);
        // Settings recorded without a release keep the session's.
        let profile = match settings.get(RELEASE) {
            Some(line) => SparkProfile::from_line(line)
                .ok_or_else(|| unsupported_statement(&format!("a view made under Spark {line}")))?,
            None => self.state.profile,
        };
        let mut copy = self.copied(false, profile)?;
        // The release has defaults of its own.
        let mut now = copy.meaning_settings();
        now.remove(RELEASE);
        copy.deadline = self.deadline;
        copy.query_start = self.query_start;
        copy.drain_exempt = self.drain_exempt;
        copy.request_tags = Arc::clone(&self.request_tags);
        copy.inbound_trace.clone_from(&self.inbound_trace);
        copy.inbound_baggage = Arc::clone(&self.inbound_baggage);
        copy.request_inbound = self.inbound();
        copy.state.conf.update(|config| {
            for key in now
                .keys()
                .filter(|key| !settings.contains_key(*key) && !kept(key))
            {
                config.unset(key);
            }
            for (key, value) in settings
                .iter()
                .filter(|(key, value)| *key != RELEASE && now.get(*key) != Some(value))
            {
                config.set(key, value)?;
            }
            Ok(())
        })?;
        if let Some(path) = settings.get(SQL_DEFAULT_PATH.key) {
            let entries = crate::sql_path::default_entries(path);
            copy.state.catalog.set_path(entries);
        }
        Ok(copy)
    }
}

/// The analysis inputs of one query and the versions they were taken at.
#[derive(Clone)]
pub(crate) struct QueryEnv {
    pub(crate) config: Arc<Config>,
    /// What an estimate asked its memory totals for (MEM-EST, design 4.3); `None`: this session.
    pub(crate) memory_target: Option<krishiv_exec::planner::MemoryTarget>,
    /// Set by a file write, whose profile is recorded after its commit: see [`crate::profile_history::HistoryHold`].
    pub(crate) history_hold: Option<Arc<crate::profile_history::HistoryHold>>,
    /// Where a write into a table keeps the records `onBadRecord=dead_letter` skips: see [`crate::dead_letters`].
    pub(crate) bad_records: Option<Arc<krishiv_types::bad_record::BadRecords>>,
    /// The query's I/O context: every read, scan and write of the query goes
    /// through it, so its counters are the query's own.
    pub(crate) io: krishiv_io::IoContext,
    pub(crate) parser: ParserOptions,
    pub(crate) analysis: AnalysisContext,
    pub(crate) catalog: Arc<QueryCatalog>,
    pub(crate) conf_version: u64,
    pub(crate) catalog_epoch: u64,
    /// The variable version the query's snapshot was taken at: a cached
    /// resolved plan is reused only while it is unchanged.
    pub(crate) variables_version: u64,
    /// The cache's invalidation generation before the query was analyzed.
    pub(crate) cache_generation: u64,
    /// `krishiv.cache.maxBytes` of the query's configuration snapshot.
    pub(crate) cache_cap: usize,
    /// The registry in `analysis`, as itself: the function map the query
    /// reads and the texts of function bodies.
    pub(crate) sql_functions: Arc<QueryFunctions>,
    /// [`FunctionRegistry::version`] of `analysis.functions`.
    pub(crate) functions_version: u64,
    /// The access policy's version when the query started: an analysis made under another one
    /// is not reused, since its reads were authorized under the old rules.
    pub(crate) policy_version: u64,
    /// The statement as the session may show it (redacted), for
    /// `system.queries`; `None` for a query no SQL text started.
    pub(crate) text: Option<Arc<str>>,
    /// The same text with the map from original offsets, to render the span of a run-time
    /// error ([`crate::run_site::resolve_site`]).
    pub(crate) redacted: Option<Arc<RedactedSql>>,
    /// The statement's class (`StatementClass::name`), for `system.queries`.
    pub(crate) statement_class: Option<&'static str>,
    /// The id of the `system.queries` row the statement's latest query began, if any: `sql`
    /// records a refusal only for a statement that never got a row, and a write corrects its row
    /// when a step after its run fails. Statement-local, so another statement of the same
    /// session cannot set or clear it.
    pub(crate) row: Arc<std::sync::Mutex<Option<String>>>,
    /// What the statement's checks asked (its reads and write targets), shared with its frame's later
    /// analyses: the `finished` event's `reads` and `writes` (SN3).
    pub(crate) used: Arc<crate::events::StatementUses>,
    /// The spans of the names substituted for `IDENTIFIER(..)` clauses (`lower_identified`).
    pub(crate) identifier_spans: Arc<[krishiv_sql::ast::Span]>,
    /// The `IDENTIFIER(..)` text each of `identifier_spans` replaced (empty for `CACHE TABLE`).
    pub(crate) identifier_written: Arc<[String]>,
    /// The salt of the statement's unseeded `TABLESAMPLE` seeds
    /// ([`PlanningContext::sample_salt`](krishiv_exec::planner::PlanningContext::sample_salt)):
    /// drawn once per DataFrame and kept when it is analyzed again, so its
    /// actions sample the same rows.
    pub(crate) sample_salt: u64,
    /// The observations and sinks of the frame the query runs (`Dataset.observe`): every run of
    /// the query, whatever the action, completes them (`run_on_query_logged`).
    pub(crate) observers: Arc<crate::dataframe::Observers>,
    /// Set by `analyze_in` when the plan inlines a `SQL SECURITY DEFINER` view whose query the
    /// principal may not see as an invoker (review M2, the rule `EXPLAIN` follows): the query's
    /// operators (names, text metrics, row counts of the definer's plan) are kept out of
    /// `system.operators` and its profile out of the persisted history.
    pub(crate) withhold_profile: Arc<std::sync::atomic::AtomicBool>,
    /// A trial analysis (P3 PR-14d): its read denials are answers, not refusals, so they write no
    /// `krishiv::audit` record ([`crate::access::audit_read`]) and the policy is not told of them.
    /// Built [`QuietDenials::default`] (off); only [`Self::set_quiet_denials`] turns it on, together
    /// with the quiet `analysis.policy`, and only a caller that falls back to an analysis of its own,
    /// which is audited, calls it (T063 review R2-1 Q1).
    pub(crate) quiet: QuietDenials,
    /// The session's table functions, as `analysis.table_functions` holds them: asking the analysis's
    /// policy ([`Self::set_quiet_denials`]), so a trial's `Usage` check before a Python UDTF's `analyze`
    /// tells the policy nothing either.
    pub(crate) udtfs: Arc<crate::python_udfs::SessionTableFunctions>,
    /// In a session limited to built-in functions, the first other function the query named.
    pub(crate) refused: Option<Arc<super::builtins_only::RefusedFunction>>,
    /// Why this query's spill directory could not be set up, if it could not (PY-078): the query
    /// then reports its memory error as that failure. Shared by the clones of one statement's env.
    pub(crate) spill_failure: Arc<std::sync::Mutex<Option<KrishivError>>>,
    /// How long the query took to plan (MODES-2): shared by the clones of one statement's env, so the
    /// parse, the analysis and an action's physical planning add to one clock that the run reads
    /// into `system.queries.planning_ns`.
    pub(crate) planning: Arc<PlanningClock>,
    /// The engine runs this query for itself (a cache fill, a checkpoint, a row-level command's
    /// find query): its rows never reach a caller, so no result cap applies to it.
    pub(crate) internal: bool,
    /// The plan only reads the rows a command already made: it has no plan shape.
    pub(crate) command_rows: bool,
}

/// The planning time of one statement's query: from the start of its parse (or of its analysis, for
/// a query no SQL text started) to the end of its analysis, plus the optimization and physical
/// planning of each run (file listing and footers included). A run takes what has accumulated
/// since the previous run ([`Self::take`]): the analysis counts once, in the first run that uses it.
#[derive(Debug, Default)]
pub(crate) struct PlanningClock {
    /// When the statement's text began to parse; unset for a query no SQL text started.
    parse_started: std::sync::OnceLock<std::time::Instant>,
    /// Nanoseconds planned and not yet taken by a run.
    pending_ns: std::sync::atomic::AtomicU64,
    /// The env's I/O read counter as far as runs have counted it: a run's `bytes_read` starts here, so
    /// the reads of its analysis and planning (schema inference, footers, distinct-value samples)
    /// count, and a later run of the same analysis does not count them again.
    bytes_counted: std::sync::atomic::AtomicU64,
    /// The shape fingerprint of the last plan made to run (`krishiv_plan::plan_shape_hash`).
    shape: std::sync::Mutex<Option<u128>>,
    /// The same counts per storage location.
    locations_counted: std::sync::Mutex<Vec<krishiv_io::LocationBytes>>,
}

impl PlanningClock {
    /// Marks the start of the statement's parse; a later call (a statement the first one runs)
    /// leaves the first start.
    pub(crate) fn parse_started(&self, at: std::time::Instant) {
        let _ = self.parse_started.set(at);
    }

    /// Adds the analysis that began at `began` and ends now: from the statement's parse when it had
    /// one (the parse and the access checks before the analysis count too), else from `began`.
    pub(crate) fn analysis_done(&self, began: std::time::Instant) {
        let from = self.parse_started.get().copied().unwrap_or(began);
        self.add(from.elapsed());
    }

    /// Keeps the shape of a plan made to run, for its finished event.
    pub(crate) fn set_shape(&self, shape: u128) {
        *self
            .shape
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(shape);
    }

    /// The shape of the last plan made to run; a later action on the same frame reads it again.
    pub(crate) fn shape(&self) -> Option<u128> {
        *self
            .shape
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The bytes of the env's I/O context no run has counted yet start after this value.
    pub(crate) fn bytes_counted(&self) -> u64 {
        self.bytes_counted
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// The per-location counts at [`Self::bytes_counted`].
    pub(crate) fn locations_counted(&self) -> Vec<krishiv_io::LocationBytes> {
        self.locations_counted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// A run counted the env's reads per location up to `counted`.
    pub(crate) fn count_locations(&self, counted: &[krishiv_io::LocationBytes]) {
        let mut all = self
            .locations_counted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // As `count_bytes`: two runs of one analysis may report out of order.
        krishiv_io::LocationBytes::keep_larger(&mut all, counted);
    }

    /// A run counted the env's reads up to `read` bytes.
    pub(crate) fn count_bytes(&self, read: u64) {
        self.bytes_counted
            .fetch_max(read, std::sync::atomic::Ordering::AcqRel);
    }

    /// Adds `spent` (one physical planning of a run).
    pub(crate) fn add(&self, spent: std::time::Duration) {
        let ns = u64::try_from(spent.as_nanos()).unwrap_or(u64::MAX);
        self.pending_ns
            .fetch_add(ns, std::sync::atomic::Ordering::Relaxed);
    }

    /// The planning time accumulated since the previous run, as `system.queries.planning_ns`.
    pub(crate) fn take(&self) -> i64 {
        let ns = self
            .pending_ns
            .swap(0, std::sync::atomic::Ordering::Relaxed);
        i64::try_from(ns).unwrap_or(i64::MAX)
    }
}

/// Whether a [`QueryEnv`] is a trial analysis; its flag is private to this module, so it is set only
/// through [`QueryEnv::set_quiet_denials`], with the policy to match.
#[derive(Clone, Default)]
pub(crate) struct QuietDenials {
    on: bool,
    /// Where the trial leaves the whole error of a refused definer view.
    whole: Option<WholeRefusal>,
}

/// The first definer view's failure of a trial analysis, before its redaction: what the audit record
/// of the refusal holds when the trial's caller writes one. Never shown to the reader.
pub(crate) type WholeRefusal = Arc<std::sync::Mutex<Option<KrishivError>>>;

impl QueryEnv {
    /// Whether this is a trial analysis ([`Self::set_quiet_denials`]).
    pub(crate) fn quiet_denials(&self) -> bool {
        self.quiet.on
    }

    /// Whether this analysis is an ordinary one that asks `policy` itself (the session's): what a kept
    /// analysis must be, so the checks made with it later are audited and told to the policy.
    pub(crate) fn asks_policy(
        &self,
        policy: &Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
    ) -> bool {
        !self.quiet.on && std::ptr::addr_eq(Arc::as_ptr(&self.analysis.policy), Arc::as_ptr(policy))
    }

    /// Makes this analysis a trial (`quiet`, P3 PR-14d) or an ordinary one: [`Self::quiet_denials`],
    /// and the policy every read check of the analysis asks (`analysis.policy`, Bind's and the
    /// session's alike): `policy` itself, or for a trial `policy` behind
    /// [`crate::access::QuietPolicy`], which decides as `policy` does but is never told of a refusal
    /// (T063 review R2-1), so the provider counts and audits nothing for a trial either.
    pub(crate) fn set_quiet_denials(
        &mut self,
        quiet: bool,
        policy: &Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
    ) {
        self.quiet = QuietDenials {
            on: quiet,
            whole: None,
        };
        self.analysis.policy = if quiet {
            Arc::new(crate::access::QuietPolicy::new(Arc::clone(policy)))
        } else {
            Arc::clone(policy)
        };
        let udtfs = Arc::new(self.udtfs.with_policy(&self.analysis.policy));
        self.analysis.table_functions =
            super::builtins_only::table_functions(self.refused.as_ref(), Arc::clone(&udtfs) as _);
        self.udtfs = udtfs;
    }

    /// Has this trial leave the whole error of a definer view's failure in `slot`.
    pub(crate) fn leave_refusal_in(&mut self, slot: &WholeRefusal) {
        self.quiet.whole = Some(Arc::clone(slot));
    }

    /// Keeps `e`, a definer view's failure not yet redacted, for the caller of this trial. Only the
    /// first is kept: a view around this one fails with an error that is already redacted.
    pub(crate) fn keep_whole_refusal(&self, e: &KrishivError) {
        if let Some(slot) = &self.quiet.whole {
            slot.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get_or_insert_with(|| e.clone());
        }
    }
}

impl QueryEnv {
    /// Whether every catalog in `epochs` (an analysis's [`ContextFingerprint::catalog_epochs`],
    /// the catalogs it consulted) is still visible to this query and at the epoch it was read at.
    /// `catalog_epoch` covers only the session's own catalog; a declared catalog's table changes
    /// with that catalog's epoch, and a catalog no longer visible is absent here.
    ///
    /// [`ContextFingerprint::catalog_epochs`]: krishiv_plan::analyzer::ContextFingerprint::catalog_epochs
    pub(crate) fn catalogs_at(&self, epochs: &BTreeMap<String, u64>) -> bool {
        epochs.iter().all(|(name, &epoch)| {
            self.analysis
                .catalogs
                .catalog(name)
                .is_some_and(|c| c.epoch() == epoch)
        })
    }
}

/// A batch query's result rows: insert-only, so a weight other than 1 is a
/// broken invariant, never dropped silently.
pub(super) fn into_record_batch(batch: Batch) -> Result<RecordBatch, KrishivError> {
    match batch.into_parts() {
        (data, Weights::Const(1)) => Ok(data),
        _ => Err(internal("a batch query produced weighted rows".to_owned())),
    }
}

pub(crate) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The `path` option values of `paths`, typed (a URL's credentials stay
/// secret).
pub(crate) fn typed_paths<S: AsRef<str>>(paths: impl IntoIterator<Item = S>) -> Vec<OptionValue> {
    paths
        .into_iter()
        .map(|p| OptionValue::from_user("path", p.as_ref()))
        .collect()
}

/// A read by path of `format`.
pub(crate) fn read_files(
    format: &str,
    paths: Vec<OptionValue>,
    options: BTreeMap<String, OptionValue>,
) -> LogicalPlan {
    LogicalPlan::new(PlanNode::Read(ReadSource::files(
        format.to_owned(),
        paths,
        options,
    )))
}

impl Session {
    /// The version of the access policy this session runs under.
    #[doc(hidden)]
    #[must_use]
    pub fn access_policy_version(&self) -> u64 {
        self.state.policy.version().0
    }

    /// What a query's plans are instantiated with in this process: the
    /// query's tables, its UDFs, and its spill scope under the session's
    /// spill directory (created at instantiation). Writes build their sink
    /// from the plan with the query's I/O context, formats and configuration;
    /// batch splits resolve through the session's relation store.
    pub(crate) fn worker(&self, env: &QueryEnv) -> WorkerContext {
        let worker = WorkerContext::new(
            Arc::clone(&env.catalog) as Arc<dyn krishiv_exec::planner::TableProviderResolver>
        )
        .with_udfs(Arc::clone(&self.state.udfs))
        .with_relations(Arc::clone(&self.state.relations))
        .with_spill_scopes(Arc::new(QuerySpill {
            state: Arc::clone(&self.state),
            failure: Arc::clone(&env.spill_failure),
        }))
        .with_io(env.io.clone())
        .with_formats(Arc::clone(&self.state.runtime.formats))
        .with_config(Arc::clone(&env.config))
        .with_execution_reads(Arc::default());
        self.with_python_runtime(worker)
    }

    /// What a streaming query's operators are instantiated with. It holds no reference to the
    /// session, whose last handle going away must stop the query, so there is no spill scope here:
    /// the operators a streaming plan is lowered to (projections and filters) never spill.
    #[cfg(feature = "streaming")]
    pub(crate) fn stream_worker(&self, env: &QueryEnv) -> WorkerContext {
        let worker = WorkerContext::new(
            Arc::clone(&env.catalog) as Arc<dyn krishiv_exec::planner::TableProviderResolver>
        )
        .with_udfs(Arc::clone(&self.state.udfs))
        .with_io(env.io.clone())
        .with_formats(Arc::clone(&self.state.runtime.formats))
        .with_config(Arc::clone(&env.config));
        self.with_python_runtime(worker)
    }
}

#[cfg(test)]
mod quiet_tests {
    use std::sync::{Arc, Mutex};

    use futures::executor::block_on;
    use krishiv_common::error::{ErrorClass, KrishivError};
    use krishiv_common::secret::OptionValue;
    use krishiv_plan::analyzer::{
        AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
    };
    use krishiv_plan::{LogicalPlan, PlanNode, ReadSource};

    /// Denies `USAGE` on every secret scope; records each refusal it is told of.
    #[derive(Default)]
    struct NoSecrets(Mutex<Vec<String>>);

    impl AccessPolicy for NoSecrets {
        fn version(&self) -> PolicyVersion {
            PolicyVersion(1)
        }

        fn check<'a>(
            &'a self,
            _: &'a Principal,
            securable: &'a Securable,
            privilege: Privilege,
        ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
            let d =
                if matches!(securable, Securable::Secret { .. }) && privilege == Privilege::Usage {
                    AccessDecision::Deny {
                        reason: "private".to_owned(),
                    }
                } else {
                    AccessDecision::Allow
                };
            Box::pin(std::future::ready(Ok(d)))
        }

        fn denied(&self, _: &Principal, securable: &Securable, privilege: Privilege) {
            self.0
                .lock()
                .unwrap()
                .push(format!("{privilege} {securable}"));
        }
    }

    /// Review Q3: a trial analysis refused by a secret's `USAGE` (asked by Bind, through the
    /// analysis' policy) tells the policy nothing; the ordinary analysis of the same frame does.
    #[test]
    fn a_trials_secret_usage_refusal_is_not_told() {
        let policy = Arc::new(NoSecrets::default());
        let s = crate::Session::builder()
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .build()
            .unwrap();
        let read = LogicalPlan::new(PlanNode::Read(ReadSource::files(
            "parquet",
            vec![OptionValue::from_user("path", "/data/x")],
            [("token".to_owned(), OptionValue::reference("prod", "key"))]
                .into_iter()
                .collect(),
        )));
        let df = crate::DataFrame::new(s, Arc::new(read));
        let denied = |r: Result<_, KrishivError>| matches!(r, Err(e) if e.error_class() == ErrorClass::KrishivInsufficientPermissions);
        assert!(denied(block_on(df.trial_analysis())));
        assert!(policy.0.lock().unwrap().is_empty());
        assert!(denied(block_on(df.analysis())));
        assert_eq!(policy.0.lock().unwrap().len(), 1);
    }

    /// T063 review R2-1 Q2: a trial analysis that passes is kept as the frame's ordinary one, which
    /// asks the session's own policy again (not the trial's `QuietPolicy`), so a later check made
    /// with it is told to the policy.
    #[test]
    fn a_kept_trial_analysis_asks_the_sessions_policy() {
        let s = crate::Session::new().unwrap();
        let policy = &s.state.policy;
        // A fresh env is ordinary and asks the session's policy; made a trial, it is quiet and asks a
        // `QuietPolicy` instead.
        let mut env = s.query_env();
        assert!(env.asks_policy(policy) && !env.quiet_denials());
        env.set_quiet_denials(true, policy);
        assert!(env.quiet_denials() && !env.asks_policy(policy));
        // A frame never analyzed, analyzed as a trial, keeps an ordinary analysis.
        let df = s.range(0, 3, 1, None);
        let kept = block_on(df.trial_analysis()).unwrap();
        assert!(kept.env.asks_policy(policy));
        assert!(block_on(df.analysis()).unwrap().env.asks_policy(policy));
    }
}

#[cfg(test)]
mod planning_clock_tests {
    use super::PlanningClock;
    use std::time::{Duration, Instant};

    #[test]
    fn a_run_takes_what_was_planned_since_the_previous_run() {
        let clock = PlanningClock::default();
        clock.add(Duration::from_nanos(7));
        clock.add(Duration::from_nanos(5));
        assert_eq!(clock.take(), 12);
        // A second run of the same analysis planned nothing more.
        assert_eq!(clock.take(), 0);
    }

    #[test]
    fn the_analysis_counts_from_the_start_of_the_parse() {
        let clock = PlanningClock::default();
        let parsed = Instant::now();
        clock.parse_started(parsed);
        // A nested statement's start leaves the outer one.
        clock.parse_started(parsed + Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(2));
        clock.analysis_done(Instant::now());
        assert!(clock.take() >= 2_000_000);
    }

    #[test]
    fn without_a_parse_the_analysis_counts_from_its_own_start() {
        let clock = PlanningClock::default();
        let began = Instant::now();
        std::thread::sleep(Duration::from_millis(2));
        clock.analysis_done(began);
        assert!(clock.take() >= 2_000_000);
    }
}

/// Whether queries fold into the metrics registry: `krishiv.metrics.enabled`
/// (default false).
pub(crate) fn metrics_enabled(config: &Config) -> bool {
    config
        .get(&METRICS_ENABLED)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(false)
}
