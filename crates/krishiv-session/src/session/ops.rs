// SPDX-License-Identifier: Apache-2.0
//! Session methods of the write path (target paths, qualified paths), running work on the session's executor, and
//! the helpers that read the session state.

use super::*;
use crate::events::{COMMITTED, DEDUPLICATED, SKIPPED, Wrote};

impl Session {
    /// Runs `work` on the session's executor, so that it finds the
    /// runtime its I/O needs whatever runtime (if any) polls the caller;
    /// dropping the returned future aborts the work.
    pub(crate) async fn on_executor<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, KrishivError>> + Send + 'static,
    ) -> Result<T, KrishivError> {
        // Boxed: the work is held once, not in both futures (`clippy::large_futures` at the callers).
        self.on_executor_reasoned(Box::pin(work)).await.0
    }

    /// [`Self::on_executor`], also returning the reason the action was ended
    /// with before any query of it was reserved, if it was (for the row of a
    /// statement that ended before its query existed).
    pub(crate) async fn on_executor_reasoned<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, KrishivError>> + Send + 'static,
    ) -> (Result<T, KrishivError>, Option<crate::CancelReason>) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        // Registered from here on: `cancel` and `interrupt_all` reach the
        // action during analysis and planning too (`action.rs`).
        let action = self.state.runtime.actions.begin_tagged(
            self.state.number,
            self.operation_id().map(crate::QueryId::as_str),
            self.tagging(),
        );
        let reason = action.reason();
        let work = ran::in_running_command(work);
        let task = self.state.runtime.executor.spawn(
            WorkloadClass::Interactive,
            Box::pin(async move {
                // The caller may be gone; its result is then not needed.
                let _ = tx.send(action.run(work).await);
            }),
        );
        let _abort = AbortOnDrop(task);
        let result = match rx.await {
            Ok(result) => result,
            Err(_) => Err(internal("a session task ended without a result".to_owned())),
        };
        (result, reason.ended_with())
    }

    /// A fresh DataFrame plan id.
    pub(crate) fn next_plan_id(&self) -> PlanId {
        PlanId(self.state.plan_ids.fetch_add(1, Ordering::Relaxed))
    }

    /// A fresh SQL source id for a view lowering (see `sql_sources`).
    pub(crate) fn next_source_id(&self) -> SourceId {
        SourceId(self.state.sql_sources.fetch_add(1, Ordering::Relaxed))
    }

    /// As [`Self::run`] for a query the engine runs for itself: its rows go to the engine, not to
    /// a caller, so the result caps of its resource group do not apply (`QueryEnv::internal`).
    pub(crate) async fn run_internal(
        &self,
        physical: &krishiv_exec::planner::PhysicalPlan,
        env: &super::QueryEnv,
    ) -> Result<super::RecordBatchStream, krishiv_common::error::KrishivError> {
        let mut env = env.clone();
        env.internal = true;
        self.run(physical, &env).await
    }

    /// Charges every byte `query` reads from now on to `krishiv.query.maxScanBytes`, or to
    /// `fixed` (a resource group's limit) when that is smaller
    /// ([`crate::cancel::watch_scan_bytes`]), with this session's history row `row_id`.
    pub(crate) fn watch_scan_bytes(
        &self,
        query: &Arc<QueryContext>,
        config: &Config,
        fixed: Option<u64>,
        row_id: &str,
    ) {
        crate::cancel::watch_scan_bytes(
            query,
            config,
            fixed,
            &self.state.runtime.history,
            self.state.queries.session_id(),
            row_id,
        );
    }

    /// `stream` under the result caps `limits` fixes ([`crate::cancel::cap_result`]), or
    /// `stream` itself when it fixes none.
    pub(crate) fn cap_result(
        &self,
        stream: crate::RecordBatchStream,
        query: &Arc<QueryContext>,
        limits: crate::admission::QueryLimits,
        row_id: &str,
    ) -> crate::RecordBatchStream {
        if !limits.caps_result() {
            return stream;
        }
        crate::cancel::cap_result(
            stream,
            Arc::clone(query),
            limits,
            Arc::clone(&self.state.runtime.history),
            self.state.queries.session_id(),
            row_id,
        )
    }

    /// The object stores one query's declared-catalog reads use: its configuration snapshot
    /// `config`, the runtime's scheduler and the session's working directory.
    pub(crate) fn declared_stores(
        &self,
        config: &Arc<krishiv_common::config::Config>,
    ) -> crate::catalog_registry::ScopedStores {
        let stores = crate::catalog_registry::ScopedStores::new(
            Arc::clone(config),
            Arc::clone(&self.state.io),
            self.state.cwd.clone(),
        );
        #[cfg(feature = "hdfs")]
        if self.state.runtime.opens_hdfs() {
            return stores.with_local_hdfs();
        }
        stores
    }

    /// A query that reads something besides `system.*` is refused with `KRISHIV_SERVER_DRAINING`
    /// while the server drains (design P3-T066 §5.1); its row `log_id` closes as failed.
    pub(crate) fn refuse_query_while_draining(&self, log_id: &str) -> Result<(), KrishivError> {
        if self.drain_exempt || !self.state.runtime.is_draining() {
            return Ok(());
        }
        let error: KrishivError = krishiv_common::error::KrishivServerDraining {}.into();
        self.state.queries.record_failed_row(log_id, &error);
        Err(error)
    }

    /// While the server drains, a statement that writes, creates or drops is refused here, before
    /// its handler changes any catalog or file state (design P3-T066 §5.1): the command handlers
    /// do their work inside `sql`, so admission at collect would come too late. Queries are
    /// admitted when they run; `SET`, `USE`, `SHOW`, `DESCRIBE` and session variables change no
    /// shared state. The refusal leaves a failed `system.queries` row, as a refused query does.
    pub(crate) fn refuse_changes_while_draining(
        &self,
        class: krishiv_sql::StatementClass,
        redacted: &krishiv_common::redact::RedactedSql,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        use krishiv_sql::StatementClass::{Admin, Ddl, Write};
        if !self.state.runtime.is_draining() || !matches!(class, Write | Ddl | Admin) {
            return Ok(());
        }
        let error: KrishivError = krishiv_common::error::KrishivServerDraining {}.into();
        let id = self.record_refused(Some(redacted.as_str()), Some(class.name()), &error);
        *env.row
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(id);
        Err(error)
    }

    /// [`Self::sql`] and whether the statement was a command (not a query).
    pub(crate) async fn sql_kind(&self, query: &str) -> Result<(DataFrame, bool), KrishivError> {
        self.sql_kind_with(query, super::Substitution::Due).await
    }

    /// [`Self::sql_kind`] for text whose `${name}` references are already substituted or not.
    pub(crate) async fn sql_kind_with(
        &self,
        query: &str,
        substitution: super::Substitution,
    ) -> Result<(DataFrame, bool), KrishivError> {
        self.sql_ran(query, false, substitution)
            .await
            .and_then(super::Ran::into_frame)
    }

    /// [`Self::sql_kind`]; with `queries_only` a statement that is not a query is neither
    /// authorized nor run ([`super::Ran::NotAQuery`]) and records no `system.queries` row.
    pub(crate) async fn sql_ran(
        &self,
        query: &str,
        queries_only: bool,
        substitution: super::Substitution,
    ) -> Result<super::Ran, KrishivError> {
        self.check_open()?;
        let (session, text) = (self.clone(), query.to_owned());
        let row: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
        let marker = Arc::clone(&row);
        let parsed: Arc<std::sync::OnceLock<&'static str>> = Arc::default();
        let class = Arc::clone(&parsed);
        let (result, cancelled) = self
            .on_executor_reasoned(async move {
                let seq = session.state.statements.fetch_add(1, Ordering::Relaxed);
                use tracing::Instrument as _;
                let trace = crate::telemetry::QueryTrace::of(seq, &text);
                let span = trace.prepare_span(&crate::telemetry::Who::of(&session));
                session
                    .sql_here_marked(&text, marker, &class, queries_only, substitution)
                    .instrument(span)
                    .await
                    .map(|ran| match ran {
                        super::Ran::Frame(df, command) => {
                            super::Ran::Frame(df.with_trace(trace), command)
                        }
                        refused @ super::Ran::NotAQuery(_) => refused,
                    })
            })
            .await;
        // A statement refused before it ran (parse, analysis, access) is a
        // row of `system.queries` too, with the text as the session may show it
        // and, once it parsed, its class.
        // ...unless a query already ran inside `sql` (an `EXPLAIN ANALYZE`
        // that failed while it ran): that one has its row.
        if let Err(error) = &result
            && !self.unlisted
            && row.lock().unwrap_or_else(PoisonError::into_inner).is_none()
        {
            let id = self.state.queries.record_refused(
                crate::system::TextPolicy::from_config(&self.state.conf.snapshot()),
                Some(krishiv_sql::redact_sql(query).as_str()),
                parsed.get().copied(),
                error,
                self.operation_id(),
                self.trace_now(),
            );
            self.stamp_row(&id);
            // Ended by `cancel`/`interrupt_all` while it was analyzed (`action.rs`).
            if let Some(reason) = cancelled {
                self.state.queries.note_cancel_reason(&id, reason);
            }
        }
        result
    }

    /// This session's parser options, from its configuration: what a client passes to
    /// [`register_sql`](crate::pipeline_graph::register_sql) and to the other calls that parse a
    /// pipeline's files, and a Connect server to parse `Expression.expression_string`.
    pub fn parser_options(&self) -> ParserOptions {
        parser_options(&self.state.conf.effective(), self.state.profile)
    }

    /// The directory a write of `text` goes to, as it physically is (links in
    /// its existing part resolved): the policy is asked about the directory
    /// that is written, never about a name that a link sends elsewhere.
    /// Cloud stores are built from the query snapshot with the write's
    /// per-relation `fs.*` options overriding it (Spark's per-relation Hadoop
    /// configuration).
    pub(crate) fn locate_write_path(
        &self,
        text: &str,
        options: &BTreeMap<String, OptionValue>,
        env: &QueryEnv,
    ) -> Result<crate::access::Checked, KrishivError> {
        let at = self.locate_write_text(text, options, env)?;
        crate::access::physical(self, at, Privilege::Modify, StatementClass::Write)
    }

    /// `dir` against the session's working directory when it is relative.
    pub(crate) fn absolute_dir(&self, dir: std::path::PathBuf) -> std::path::PathBuf {
        if dir.is_relative() {
            std::path::PathBuf::from(&self.state.cwd).join(dir)
        } else {
            dir
        }
    }

    /// The path a write of `text` goes to as the caller wrote it (qualified, `.` and `..` folded in the
    /// text, no link resolved): what [`Self::locate_write_path`] resolves, and the text its denial names.
    pub(crate) fn locate_write_text(
        &self,
        text: &str,
        options: &BTreeMap<String, OptionValue>,
        env: &QueryEnv,
    ) -> Result<krishiv_exec::files::LocatedPath, KrishivError> {
        let stores = self.scoped_stores(&env.config);
        ObjectPaths::new(
            StoreId::new(LOCAL_STORE),
            self.state.cwd.clone(),
            Arc::clone(&self.state.io),
            stores,
        )
        .locate_with_options(text, options)
    }

    /// A write's options, before its target is located: locating builds the
    /// store from them (a key file is read then), so a server-scoped option is
    /// refused before any store sees it. `USAGE` on the secrets the encoder
    /// resolves, then `Manage` for a server-scoped store key.
    pub(crate) async fn authorize_write_options(
        &self,
        options: &BTreeMap<String, OptionValue>,
        table_options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        // The encoder resolves secret options (`encryptionKey`) for this principal: USAGE first.
        let r = krishiv_plan::analyzer::authorize_secret_refs(
            &*self.state.policy,
            &self.state.principal,
            options.values(),
        )
        .await;
        crate::access::audit(self, StatementClass::Write, r)?;
        self.authorize_store_options(
            StatementClass::Write,
            &self.state.conf.snapshot(),
            // A table's own stored option was authorized when it was stored.
            options
                .iter()
                .filter(|(k, v)| table_options.get(*k) != Some(*v))
                .map(|(k, _)| k.as_str()),
        )
        .await
    }

    /// Before anything is written or replaced (an overwrite deletes first):
    /// `Modify` and `Create` on the path, both whether or not it exists, so a
    /// denial never tells whether it does. The options were checked before the
    /// path was located (`authorize_write_options`).
    pub(crate) async fn authorize_write_path(
        &self,
        checked: &crate::access::Checked,
    ) -> Result<(), KrishivError> {
        crate::access::authorize_checked(
            self,
            checked,
            &[Privilege::Modify, Privilege::Create],
            StatementClass::Write,
        )
        .await
    }

    /// `Manage` on the cluster when `options` hold a server-scoped store key
    /// (`krishiv_io::is_server_scoped_option`: endpoints, regions, accounts, key files; not inline
    /// credentials), or when the session's configuration `config` changed one from what the
    /// session was built with (P3-T067b). A store built from them could send the server's own
    /// credentials to another host. Admin only in server mode; embedded use (`AllowAll`) is
    /// unchanged.
    pub(crate) async fn authorize_store_options<'a>(
        &self,
        class: StatementClass,
        config: &krishiv_common::config::Config,
        options: impl Iterator<Item = &'a str>,
    ) -> Result<(), KrishivError> {
        let r = self
            .check_store_options(&*self.state.policy, config, options)
            .await;
        crate::access::audit(self, class, r)
    }

    /// [`Self::authorize_store_options`] without the audit record, asking `policy`, for a caller
    /// that logs it (an analysis, through [`crate::access::audit_read`], silent in a trial, whose
    /// policy is quiet too).
    pub(crate) async fn check_store_options<'a>(
        &self,
        policy: &dyn krishiv_plan::analyzer::AccessPolicy,
        config: &krishiv_common::config::Config,
        mut options: impl Iterator<Item = &'a str>,
    ) -> Result<(), KrishivError> {
        if !options.any(krishiv_io::is_server_scoped_option)
            && !self.state.conf.store_settings_changed(config)
        {
            return Ok(());
        }
        authorize(
            policy,
            &self.state.principal,
            &Securable::System("cluster".to_owned()),
            Privilege::Manage,
        )
        .await
    }

    /// Whether [`Self::authorize_store_options`] of `options` asks `Manage` on the cluster under the
    /// session's stored configuration (what a DDL run passes): the analyze API lists it then.
    pub(crate) fn store_options_asked<'a>(
        &self,
        mut options: impl Iterator<Item = &'a str>,
    ) -> bool {
        options.any(krishiv_io::is_server_scoped_option)
            || self
                .state
                .conf
                .store_settings_changed(&self.state.conf.snapshot())
    }

    /// `RESET key`: the key's `SET` check ([`Self::authorize_set_key`]), then the unset.
    pub(crate) async fn unset_key(&self, key: &str) -> Result<(), KrishivError> {
        self.authorize_set_key(key).await?;
        self.conf().unset(key)
    }

    /// `SET key = ..` (or `RESET key`) of a key only an administrator may change is `Manage`
    /// on the cluster (ADR 0046 §3): a registry key settable by `admin` (its Spark alias too),
    /// or a server-scoped store key (P3-T067b). Any other key passes. Asked before the value
    /// is stored, so a refused `SET` changes nothing. A `startup` key is refused by the
    /// configuration itself, for every principal (`CANNOT_MODIFY_STATIC_CONFIG`).
    ///
    /// Public for server adapters that set configuration outside SQL (Spark Connect's `Config`
    /// RPC), so they ask exactly what `SET` asks; not meant as user API.
    ///
    /// # Errors
    /// `KRISHIV_INSUFFICIENT_PERMISSIONS` (42501) when the principal lacks `Manage`; the
    /// denial is audited and counted like every other. `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` for
    /// any key in a read-only session ([`Self::is_read_only`]).
    pub async fn authorize_set_key(&self, key: &str) -> Result<(), KrishivError> {
        // ON-E1: a read-only session changes no setting, whatever the key.
        if self.state.mode.restricted() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        if krishiv_common::config::lookup(key)
            .or_else(|| {
                krishiv_common::config::lookup(krishiv_common::config::resolve_alternative(key))
            })
            .is_some_and(|e| e.settable_by == krishiv_common::config::SettableBy::Admin)
        {
            let r = authorize(
                &*self.state.policy,
                &self.state.principal,
                &Securable::System("cluster".to_owned()),
                Privilege::Manage,
            )
            .await;
            return crate::access::audit(self, StatementClass::Session, r);
        }
        if !krishiv_io::is_server_scoped_option(key) {
            return Ok(());
        }
        self.authorize_store_options(
            StatementClass::Session,
            &self.state.conf.snapshot(),
            std::iter::once(key),
        )
        .await
    }

    /// The file format named `format`, which must be one the engine writes:
    /// the Spark file sources it does not write fail with
    /// `KRISHIV_UNSUPPORTED_FEATURE`.
    pub(crate) fn writable_format(
        &self,
        format: &str,
    ) -> Result<Arc<dyn krishiv_io::FileFormat>, KrishivError> {
        match self.state.runtime.formats.get(format) {
            Ok(found) => Ok(found),
            Err(e) => {
                if is_spark_file_source(format) {
                    return Err(KrishivUnsupportedFeature {
                        feature: format!("writing the {format} format"),
                    }
                    .into());
                }
                Err(e)
            }
        }
    }

    /// What a write of `schema` in `format` with `options` would refuse before it
    /// touches anything: a format the engine does not write, duplicate output
    /// columns, options the format rejects (`partition_by` columns are left out of the format check). `saveAsTable` in overwrite mode asks
    /// this before it drops the old table.
    pub(crate) fn check_write_ready(
        &self,
        format: &str,
        options: &BTreeMap<String, OptionValue>,
        schema: &SchemaRef,
        partition_by: &[String],
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let case_sensitive = env.analysis.conf.case_sensitive;
        unique_columns(schema, case_sensitive)?;
        // The files hold the data columns only: the partition columns live in the directory names
        // (the text format takes one string data column beside them), as `write_files` checks.
        let data_schema: SchemaRef = if partition_by.is_empty() {
            Arc::clone(schema)
        } else {
            let fields: Vec<_> = schema
                .fields()
                .iter()
                .filter(|f| {
                    !partition_by.iter().any(|p| {
                        if case_sensitive {
                            p == f.name()
                        } else {
                            p.eq_ignore_ascii_case(f.name())
                        }
                    })
                })
                .cloned()
                .collect();
            Arc::new(arrow_schema::Schema::new(fields))
        };
        let schema = &data_schema;
        let format = self.writable_format(format)?;
        let user = format.options().without_session_confs(options);
        let (parsed, _) = format.options().parse(&user, &env.config)?;
        // The framework options the format schema skips (`maxRecordsPerFile`).
        max_records_per_file(options, format.name(), &env.config)?;
        // What the writer would refuse once it exists (a Parquet codec that is not one, a CSV
        // option combination, a schema the format cannot hold): the same check `write` makes.
        format
            .check_write(schema, &parsed)
            .map_err(|e| e.into_error("the table"))?;
        Ok(())
    }

    /// Writes the result of `physical` to the directory `path` in
    /// `format` with `mode` (`df.write`): the files under their final
    /// names, then the directory's commit (`_SUCCESS`, the removal of
    /// orphaned attempt files, and the removal of what an overwrite
    /// replaces). A failed or cancelled write deletes its files and leaves
    /// the directory as it was. The plan carries the write as data; the
    /// commit runs from the plan's result rows (one per file: `path`,
    /// `size`, `rows`). Returns the directories below `path` that hold the
    /// committed files (`col=value/...` of a partitioned write, in their
    /// escaped form; empty for an unpartitioned one or when nothing was
    /// written).
    pub(crate) async fn write_files(
        &self,
        physical: Planned,
        env: &QueryEnv,
        target: WriteTarget,
        types: &[DataType],
        pre: &mut Option<Admitted>,
        dry: bool,
    ) -> Result<Vec<String>, KrishivError> {
        let WriteTarget {
            bucket,
            format,
            mode,
            path,
            options,
            table_options,
            partition_by,
            skip_duplicate_check,
            refuse_empty_schema,
            replace_under,
            overwrite_dynamic,
            bad_records,
            table,
        } = target;
        let mode = SaveMode::parse(&mode)?;
        if !skip_duplicate_check {
            unique_columns(physical.schema(), env.analysis.conf.case_sensitive)?;
        }
        let format = self.writable_format(&format)?;
        if refuse_empty_schema {
            super::writes::check_not_empty(format.name(), types)?;
        }
        let user = format.options().without_session_confs(&options);
        let (parsed, _) = format.options().parse(&user, &env.config)?;
        let Some(text) = path.as_plain() else {
            return Err(KrishivUnsupportedFeature {
                feature: "write paths with credentials".to_owned(),
            }
            .into());
        };
        let schema = Arc::clone(physical.schema());
        // The analyzer's types where the plan's Arrow types don't say them.
        let column_types: BTreeMap<usize, DataType> = schema
            .fields()
            .iter()
            .zip(types)
            .enumerate()
            .filter(|(_, (f, t))| {
                t.to_arrow_field_with_storage(f.name(), f.data_type().clone(), f.is_nullable())
                    .is_ok_and(|tagged| !tagged.metadata().is_empty())
            })
            .map(|(i, (_, t))| (i, t.clone()))
            .collect();
        let partitions =
            resolve_partitions(&schema, &partition_by, env.analysis.conf.case_sensitive)?;
        if !partitions.is_empty() && partitions.len() == schema.fields().len() {
            return Err(AllPartitionColumnsNotAllowed {}.into());
        }
        // The bucket id column `bucketBy` appended, and the columns each bucket is sorted by.
        let bucket_write = match &bucket {
            None => None,
            Some(b) => {
                // `with_bucket_id` appends the bucket id as the last column.
                let column = schema.fields().len().checked_sub(1).ok_or_else(|| {
                    internal("a bucketed write without its bucket id column".to_owned())
                })?;
                let sort_by = super::writes::resolve_columns(
                    &schema,
                    &b.sort_by,
                    env.analysis.conf.case_sensitive,
                )?;
                Some(krishiv_exec::physical::BucketWrite { column, sort_by })
            }
        };
        // The format's own refusal of the columns it stores (an array in a CSV file, a bad codec),
        // before `DirectoryWrite::begin` deletes what an overwrite replaces.
        {
            let layout: Vec<usize> = partitions
                .iter()
                .map(|(i, _)| *i)
                .chain(bucket_write.as_ref().map(|b| b.column))
                .collect();
            let keep: Vec<usize> = (0..schema.fields().len())
                .filter(|i| !layout.contains(i))
                .collect();
            // The executor checks the tagged schema (`instantiate`'s `column_types` step): a Variant
            // or calendar interval is a column type the tag carries, and its refusal must come
            // before `begin` deletes what an overwrite replaces.
            let mut fields: Vec<Arc<arrow_schema::Field>> = schema.fields().to_vec();
            for (column, spark_type) in &column_types {
                if let Some(f) = fields.get_mut(*column) {
                    *f = Arc::new(spark_type.to_arrow_field_with_storage(
                        f.name(),
                        f.data_type().clone(),
                        f.is_nullable(),
                    )?);
                }
            }
            let tagged = Arc::new(arrow_schema::Schema::new_with_metadata(
                fields,
                schema.metadata().clone(),
            ));
            let stored = if keep.len() == tagged.fields().len() {
                tagged
            } else {
                Arc::new(
                    tagged
                        .project(&keep)
                        .map_err(|e| internal(format!("cannot drop the layout columns: {e}")))?,
                )
            };
            format
                .check_write(&stored, &parsed)
                .map_err(|e| e.into_error(text))?;
        }
        let dynamic = replace_under.is_some()
            || !partitions.is_empty()
                && match overwrite_dynamic {
                    Some(decided) => decided,
                    None => partition_overwrite_is_dynamic(&env.config, &options)?,
                };
        let max_records = max_records_per_file(&options, format.name(), &env.config)?;
        self.authorize_write_options(&options, &table_options)
            .await?;
        let checked = self.locate_write_path(text, &options, env)?;
        let at = checked.at.clone();
        // The query's own context: its counters are the write's bytes.
        let io = env.io.clone();
        self.authorize_write_path(&checked).await?;
        // A link swapped into the checked path since fails the write
        // before anything is replaced, and again before the commit deletes
        // what an overwrite replaces.
        crate::access::still_physical(self, &checked, Privilege::Modify, StatementClass::Write)?;
        // Checked only (`dry`): nothing is admitted or replaced.
        if dry {
            return Ok(Vec::new());
        }
        // A DataFrame's write by path is in no statement, so no check of one listed it.
        let unlisted = table.is_none()
            && !env.used.writes_a_path()
            && !super::ran::command_uses().is_some_and(|u| u.writes_a_path());
        let used = if unlisted {
            let path = Securable::Path(OptionValue::from_user("path", checked.shown.clone()));
            Arc::new(env.used.with_write(&path, Privilege::Modify))
        } else {
            Arc::clone(&env.used)
        };
        let wrote = table.map_or(Wrote::Path, Wrote::Table);
        // The query's profile waits here for the commit below.
        let hold: Arc<crate::profile_history::HistoryHold> = Arc::default();
        let held_env = QueryEnv {
            history_hold: Some(Arc::clone(&hold)),
            used,
            bad_records: bad_records
                .as_ref()
                .map(crate::dead_letters::DeadLetters::kept),
            ..env.clone()
        };
        // The admission permit before anything is replaced: `DirectoryWrite::begin` deletes what
        // an overwrite replaces, which a refused or cancelled query must not have done.
        // Admitted by the caller already (it changed something before this write), else here.
        let mut admitted = Some(match pre.take() {
            Some(admitted) => {
                if unlisted {
                    self.note_used(admitted.log_id(), &held_env);
                }
                admitted
            }
            None => {
                self.admit_query(&held_env, false, krishiv_sql::StatementClass::Write)
                    .await?
            }
        });
        // Dropped with the future (a cancelled write), it records the held entry as cancelled.
        let hold_guard = crate::profile_history::HoldGuard::new(
            Arc::clone(&hold),
            self.state.runtime.profile_history.clone(),
        );
        // The outcome of a write that ends without running its query.
        let unrun_as = |admitted: Option<&Admitted>, outcome| {
            if let Some(a) = admitted {
                self.state.queries.settle_files(a.log_id(), &wrote, outcome);
            }
        };
        let written = async {
            let job = job_uuid();
            // Every name of the write is resolved relative to the directory
            // opened here, never through a link (P2-T199). The registration
            // lives until the write is over.
            // `hf://`: the job's changes are staged and published below as one commit.
            let staged = self
                .stage_write(text, &options, &env.config, &at, &job)
                .await?;
            let (store, _registration, publish) = match staged {
                Some((id, registration, staged)) => (id, Some(registration), Some(staged)),
                None => {
                    let (store, registration) = self.anchor_local_write(&checked, &job)?;
                    (store, registration, None)
                }
            };
            // An overwrite deletes what it replaces here: from now on a cancel
            // reaches the write through its query, not by dropping it (`action.rs`).
            crate::action::commit_point();
            if super::writes::key_already_committed(&env.config, &options, &io, &store, &at).await?
            {
                unrun_as(admitted.as_ref(), DEDUPLICATED);
                return Ok(Vec::new());
            }
            // A key the directory cannot record (no commit log) is refused before `begin`, which deletes
            // a single file an overwrite replaces.
            super::writes::refuse_unlogged_key_early(
                &env.config,
                &options,
                &self.state.commit_log_probes,
                &io,
                &store,
                &at,
                &job,
                mode,
            )
            .await?;
            let Some(write) = DirectoryWrite::begin(
                &io,
                store.clone(),
                at.path.clone(),
                mode,
                job.clone(),
                dynamic,
            )
            .await?
            .map(|w| w.partitioned(!partitions.is_empty() || bucket.is_some())) else {
                // `ignore` found the path: nothing is written.
                unrun_as(admitted.as_ref(), SKIPPED);
                return Ok(Vec::new());
            };
            let write = match &replace_under {
                Some(under) => write.replacing_under(under)?,
                None => write,
            };
            // Boxed: the statement futures are on the recursion of nested
            // scripts, so a larger write future would overflow their stack.
            let write = Box::pin(logged_or_plain(
                write,
                &env.config,
                &self.state.commit_log_probes,
                &io,
                &store,
                &at,
                &job,
                &options,
            ))
            .await?;
            let plan = physical.try_map(|p| {
                p.into_write(WritePlan {
                    format: format.name().to_owned(),
                    // The session's conf fallbacks travel with the plan: a
                    // worker parses these options against its own config.
                    options: format.options().with_conf_fallbacks(
                        &format.options().without_session_confs(&options),
                        &env.config,
                    ),
                    store: store.key().to_owned(),
                    dir: at.path.as_ref().to_owned(),
                    job_uuid: job,
                    max_records_per_file: max_records,
                    target_file_bytes: 0,
                    partition_by: partitions.iter().map(|(i, _)| *i).collect(),
                    column_types,
                    bucket: bucket_write,
                })
            })?;
            let worker = self.worker(env);
            // The row was made before the query was planned, so without the versions it reads.
            if let Some(admitted) = &admitted {
                self.note_used(admitted.log_id(), &held_env);
                let queries = &self.state.queries;
                queries.await_files(admitted.log_id(), wrote.clone(), &checked.shown);
            }
            // A caller that drops the write from here on, or a run that does not start,
            // leaves no write `pending`. Declared before the rows, so their own
            // cancellation is recorded first.
            let id = admitted.as_ref().map(|a| a.log_id().to_owned());
            let mut pending = id
                .as_deref()
                .map(|id| crate::system::PendingFiles::new(&self.state.queries, id));
            let (rows, _, row_id) = self
                .run_on_query_logged(&plan, worker, &held_env, false, admitted.take())
                .await?;
            let mut rows = crate::run_site::resolve_sites(rows, env);
            let mut batches = Vec::new();
            while let Some(batch) = rows.next().await {
                batches.push(batch?);
            }
            drop(rows);
            // The query's stream has ended and its `system.queries` row says `finished`: a failure
            // of the steps that follow is the write's outcome, so the row is corrected.
            let after_run = async {
                let files = committed_files(&batches)?;
                if let Err(denied) = crate::access::still_physical(
                    self,
                    &checked,
                    Privilege::Modify,
                    StatementClass::Write,
                ) {
                    // The files the query wrote are under the anchor: remove
                    // them (best effort) before refusing.
                    for f in &files {
                        drop(io.delete(&store, &f.path).await);
                    }
                    return Err(denied);
                }
                // Stored before the target's commit: a failure between the two leaves records in the
                // dead-letter table that a retry stores again, never a record that is in neither.
                if let Some(dead) = &bad_records
                    && let Err(error) = self.store_dead_letters(dead).await
                {
                    for f in &files {
                        drop(io.delete(&store, &f.path).await);
                    }
                    return Err(error);
                }
                if let Some(pending) = pending.as_mut() {
                    pending.disarm();
                }
                let committed = write
                    .commit(&io, format.as_ref(), schema, &parsed, files.clone())
                    .await?;
                if let Some(staged) = &publish {
                    staged.publish().await?;
                }
                Ok(committed)
            }
            .await;
            let committed = match after_run {
                Ok(committed) => {
                    let queries = &self.state.queries;
                    queries.settle_files(&row_id, &wrote, COMMITTED);
                    committed
                }
                Err(error) => {
                    self.state.queries.fail(&row_id, &error);
                    if let Some(pending) = pending.as_mut() {
                        pending.disarm();
                    }
                    return Err(error);
                }
            };
            // The engine's own write may have replaced a cached path: entries
            // reading files are dropped, so the next action lists them again.
            // (An external change drops nothing and stays invisible.)
            self.refresh_files();
            // A write by path into a table's directory changes what the table reads.
            if let Some(local) = at.display.strip_prefix("file:") {
                self.state
                    .runtime
                    .results
                    .invalidate_path(&krishiv_exec::files::native_path(local));
            }
            let mut dirs = std::collections::BTreeSet::new();
            for f in &committed {
                let below: Vec<String> = f
                    .path
                    .prefix_match(&at.path)
                    .map(|parts| parts.map(|p| p.as_ref().to_owned()).collect())
                    .unwrap_or_default();
                if let Some((_, leaf)) = below.split_last()
                    && !leaf.is_empty()
                {
                    dirs.insert(leaf.join("/"));
                }
            }
            Ok(dirs.into_iter().collect())
        }
        .await;
        // A statement that ended before its query ran (an `ignore` that found its path, or an
        // error in the preparation) settles its row with that outcome.
        if let Some(unrun) = admitted.take() {
            match &written {
                Ok(_) => unrun.finish_ok(),
                Err(error) => unrun.fail(error),
            }
        }
        // A store error after the anchor is open may be a link swapped into
        // the path: the audited denial is what the caller sees then. A denial
        // is already audited (and counted): it is not asked about again.
        let denied = written
            .as_ref()
            .is_err_and(|e| e.error_class().name() != "KRISHIV_INSUFFICIENT_PERMISSIONS")
            .then(|| {
                crate::access::still_physical(
                    self,
                    &checked,
                    Privilege::Modify,
                    StatementClass::Write,
                )
                .err()
            })
            .flatten()
            .filter(|d| d.error_class().name() == "KRISHIV_INSUFFICIENT_PERMISSIONS");
        hold_guard.settle(denied.as_ref().or(written.as_ref().err()));
        match denied {
            Some(denied) => Err(denied),
            None => written,
        }
    }

    /// For a store that publishes a write at once (`hf://`): the job's staged store, registered
    /// for this write only. Dropped unpublished, it changes nothing.
    async fn stage_write(
        &self,
        text: &str,
        options: &BTreeMap<String, OptionValue>,
        config: &Arc<Config>,
        at: &krishiv_exec::files::LocatedPath,
        job: &str,
    ) -> Result<Option<(StoreId, StoreRegistration, Arc<dyn krishiv_io::StagedStore>)>, KrishivError>
    {
        let Some(staged) = self
            .scoped_stores(config)
            .staged_write(text, options)
            .await?
        else {
            return Ok(None);
        };
        let id = at.store.private_to(job);
        let store = Arc::clone(&staged) as Arc<dyn ObjectStore>;
        self.state.io.register_store(id.clone(), store);
        let registration = StoreRegistration {
            io: Arc::clone(&self.state.io),
            id: id.clone(),
        };
        Ok(Some((id, registration, staged)))
    }

    /// The store a directory write at `at` goes through: for a local path
    /// on Unix a [`krishiv_io::BeneathStore`] anchored at the deepest
    /// existing directory above the target, registered for this write only
    /// (messages and `EXPLAIN` still name `file`); otherwise the plain
    /// store of `at`. A target outside `krishiv.io.local.allowedRoots` is
    /// refused.
    pub(super) fn anchor_local_write(
        &self,
        checked: &crate::access::Checked,
        job: &str,
    ) -> Result<(StoreId, Option<StoreRegistration>), KrishivError> {
        let at = &checked.at;
        #[cfg(unix)]
        if let Some(anchored) = self.anchor(checked)? {
            let id = at.store.private_to(job);
            let anchored = Arc::new(anchored);
            self.state
                .io
                .register_store(id.clone(), Arc::clone(&anchored) as Arc<dyn ObjectStore>);
            self.state.io.register_staging_sweeper(id.clone(), anchored);
            let registration = StoreRegistration {
                io: Arc::clone(&self.state.io),
                id: id.clone(),
            };
            return Ok((id, Some(registration)));
        }
        let _ = job;
        Ok((at.store.clone(), None))
    }

    /// The store anchored at the deepest existing directory above a local
    /// target; `None` for any other path.
    #[cfg(unix)]
    fn anchor(
        &self,
        checked: &crate::access::Checked,
    ) -> Result<Option<krishiv_io::BeneathStore>, KrishivError> {
        let at = &checked.at;
        let Some(local) = at.display.strip_prefix("file:") else {
            return Ok(None);
        };
        // The policy may have answered before a component of the path became a link, so the
        // resolved path is held against the roots here too. `anchor` follows no link, so the
        // folder it opens is the one compared.
        let roots = &self.state.runtime.local_roots;
        if !roots.is_empty()
            && !roots
                .iter()
                .any(|r| std::path::Path::new(local).starts_with(r))
        {
            return Err(crate::access::unresolved(
                self,
                StatementClass::Write,
                &checked.shown,
                Privilege::Modify,
            ));
        }
        match krishiv_io::BeneathStore::anchor(std::path::Path::new(local)) {
            Ok(anchored) => Ok(Some(anchored)),
            Err(krishiv_io::AnchorError::Swapped(_)) => {
                // A link or file where a directory was checked: the
                // audited denial if the path now resolves elsewhere.
                crate::access::still_physical(
                    self,
                    checked,
                    Privilege::Modify,
                    StatementClass::Write,
                )?;
                Err(anchor_failed(
                    at,
                    "a component of the path is not a directory",
                ))
            }
            Err(krishiv_io::AnchorError::UnsupportedName(name)) => Err(KrishivUnsupportedFeature {
                feature: format!(
                    "writing below the directory {name:?} (a name with a control \
                     character above the target)"
                ),
            }
            .into()),
            Err(krishiv_io::AnchorError::Io(e)) => Err(anchor_failed(at, &e.to_string())),
        }
    }

    /// A streaming query's checkpoint folder at `text`, authorized as a
    /// directory write and for the privileges in `also`, and the location as errors show it.
    /// A local one is anchored as those writes are.
    #[cfg(feature = "streaming")]
    pub(crate) async fn checkpoint_root(
        &self,
        text: &str,
        also: &[Privilege],
        env: &QueryEnv,
    ) -> Result<(krishiv_stream::checkpoint_root::CheckpointRoot, String), KrishivError> {
        let options = BTreeMap::new();
        self.authorize_write_options(&options, &options).await?;
        let checked = self.locate_write_path(text, &options, env)?;
        self.authorize_write_path(&checked).await?;
        crate::access::authorize_checked(self, &checked, also, StatementClass::Write).await?;
        crate::access::still_physical(self, &checked, Privilege::Modify, StatementClass::Write)?;
        #[cfg(unix)]
        if let Some(anchored) = self.anchor(&checked)? {
            let root = krishiv_stream::checkpoint_root::CheckpointRoot::new(
                Arc::new(anchored),
                checked.at.path.clone(),
            );
            return Ok((root, checked.at.display));
        }
        let root = krishiv_stream::checkpoint_root::CheckpointRoot::new(
            self.state.io.object_store(&checked.at.store)?,
            checked.at.path.clone(),
        );
        Ok((root, checked.at.display))
    }

    /// The folder of `sink` in the checkpoint `root`, which [`Self::checkpoint_root`] gave with
    /// `location`, as a place that the session's I/O reaches: its store is registered under a
    /// private id until the returned guard is dropped.
    #[cfg(feature = "streaming")]
    pub(crate) fn sink_folder(
        &self,
        root: &krishiv_stream::checkpoint_root::CheckpointRoot,
        location: &str,
        sink: &krishiv_types::stream::SinkId,
    ) -> (
        krishiv_exec::files::LocatedPath,
        Arc<dyn std::any::Any + Send + Sync>,
    ) {
        let store = parse_object_url(location)
            .map_or_else(|_| StoreId::new(LOCAL_STORE), |url| url.store_id);
        let id = store.private_to(&uuid::Uuid::new_v4().to_string());
        self.state
            .io
            .register_store(id.clone(), Arc::clone(root.store()));
        let held = StoreRegistration {
            io: Arc::clone(&self.state.io),
            id: id.clone(),
        };
        let name = sink.to_string();
        let folder = krishiv_exec::files::LocatedPath {
            store: id,
            path: root.root().clone().join("sinks").join(name.as_str()),
            display: format!("{}/sinks/{name}", location.trim_end_matches('/')),
        };
        (folder, Arc::new(held))
    }

    /// `path` in the qualified form reads and writes use (`file:/a/b`),
    /// which the access policy is asked about.
    pub(crate) fn qualify_path(&self, path: &str) -> Result<String, KrishivError> {
        // No store is built here: cloud paths qualify through their canonical
        // display (as reads qualify them), local paths through `LocalPaths`.
        if let Ok(url) = parse_object_url(path) {
            return Ok(url.display);
        }
        Ok(
            LocalPaths::new(StoreId::new(LOCAL_STORE), self.state.cwd.clone())
                .locate(path)?
                .display,
        )
    }

    /// `path` in the form two spellings of one location share: [`Session::qualify_path`]'s, or the
    /// text without its credentials when no store here can place it (no table has such a location).
    pub(crate) fn comparable_path(&self, path: &str) -> String {
        self.qualify_path(path)
            .unwrap_or_else(|_| krishiv_common::redact::redact(path).into_owned())
    }

    /// Registers `batches` (of `schema`) as the temporary table `name`,
    /// replacing any table or view of that name.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use arrow_array::{Int32Array, RecordBatch};
    /// use arrow_schema::{DataType, Field, Schema};
    ///
    /// # let session = krishiv_session::Session::new()?;
    /// let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    /// let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
    /// session.register_batches("t", schema, vec![batch])?;
    /// let rows = futures::executor::block_on(session.table("t").collect())?;
    /// assert_eq!(rows[0].num_rows(), 2);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a column type Spark has no
    /// equivalent of; `INTERNAL_ERROR` when a batch does not have `schema`;
    /// `UNABLE_TO_ACQUIRE_MEMORY` when the relation store cannot hold the
    /// batches' bytes (its pool is unbounded, so only a shut-down pool
    /// refuses); `KRISHIV_RESERVED_TEMP_VIEW_NAME` when `name` starts with
    /// the reserved snapshot prefix `` `__krishiv_snapshot_` `` or the cache
    /// prefix `` `__krishiv_cache_` `` (in any letter case), which queries
    /// cannot spell either. `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` in a read-only session (ON-E1),
    /// as a temporary view is refused there.
    pub fn register_batches(
        &self,
        name: &str,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<(), KrishivError> {
        if self.state.mode.restricted() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        if is_unwritable_view_name(name) {
            return Err(reserved_temp_view_name(name));
        }
        let (columns, table) = self.memory_table(schema, batches)?;
        let case_sensitive = self.query_env().analysis.conf.case_sensitive;
        self.state.catalog.put(
            name,
            TempTable::Memory {
                columns,
                table: Arc::new(table),
            },
            case_sensitive,
        );
        // Replacing a table drops what was cached from the old one, and the
        // registrations over it, as replacing a temporary view does in Spark.
        self.state.cache.forget_view(name, case_sensitive);
        Ok(())
    }
}

/// Aborts a task when dropped.
struct AbortOnDrop(krishiv_exec::TaskHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The class `StatementClass::name` returned, for the admission request.
fn statement_class_named(name: &str) -> Option<krishiv_sql::StatementClass> {
    use krishiv_sql::StatementClass as C;
    [C::Read, C::Write, C::Ddl, C::Session, C::Admin]
        .into_iter()
        .find(|c| c.name() == name)
}

impl Session {
    /// Asks the admission controller for a permit for the query whose
    /// `system.queries` row is `log_id`. A controller that answers at once
    /// leaves the row `running`; one that waits shows it `queued`. A refusal
    /// closes the row as failed with the controller's error class, and a
    /// caller that drops the query while it is queued closes it `cancelled`.
    pub(super) async fn admit(
        &self,
        log_id: &str,
        env: &QueryEnv,
        exempt: bool,
        fallback: krishiv_sql::StatementClass,
    ) -> Result<crate::admission::Permit, KrishivError> {
        // A query that reads only `system.*` is never queued behind the load it inspects.
        if exempt {
            return Ok(self.exempt_permit(log_id));
        }
        self.refuse_query_while_draining(log_id)?;
        let request = QueryRequest {
            principal: Arc::clone(&self.state.principal),
            tags: self.effective_tags(),
            class: WorkloadClass::Interactive,
            source: self.state.activity.client_type(),
            // A query no SQL statement started (DataFrame, Spark Connect plan) has no class on
            // its env, and one a `SELECT` started (`spark.sql("select ..").write...`) carries
            // `READ` into the write it ends in: the entry point that admits the query names the
            // class then. A class a statement set itself (CTAS: `WRITE`, DDL) stays.
            statement_class: match env.statement_class.and_then(statement_class_named) {
                Some(krishiv_sql::StatementClass::Read) | None => Some(fallback),
                other => other,
            },
            estimate: env.catalog.estimate(),
        };
        // Only a read returns rows to its caller; a write's or a command's own query (an
        // `INSERT`'s write) and a query the engine runs for itself (a cache fill, a checkpoint,
        // a row-level command's find query: `QueryEnv::internal`) are never stopped by a result cap.
        let returns_rows =
            request.statement_class == Some(krishiv_sql::StatementClass::Read) && !env.internal;
        let controller = Arc::clone(&self.state.admission);
        let mut admit = std::pin::pin!(controller.admit(&request));
        let mut queued = QueuedRow {
            state: Arc::clone(&self.state),
            id: log_id,
            open: true,
        };
        let mut waited = std::time::Duration::ZERO;
        let admitted = match std::future::poll_fn(|cx| Poll::Ready(admit.as_mut().poll(cx))).await {
            Poll::Ready(done) => done,
            Poll::Pending => {
                let since = std::time::Instant::now();
                let _queued = self.state.runtime.work.enter_queue(self.state.number);
                // The group first: a reader that sees the row `queued` also sees its group
                // (`resource_group_infos` shows a queued caller its group from the row).
                if let Some(group) = controller.queued_group(&request) {
                    self.state.queries.set_group(log_id, &group);
                }
                self.state.queries.set_state(log_id, "queued");
                let done = admit.await;
                waited = since.elapsed();
                if done.is_ok() {
                    self.state.queries.set_state(log_id, "running");
                }
                done
            }
        };
        queued.open = false;
        match admitted {
            Ok(permit) => {
                let queued_ns = permit
                    .slot::<crate::resource_groups::GroupSlot>()
                    .map_or(0, crate::resource_groups::GroupSlot::queued_ns);
                if crate::session::env::metrics_enabled(&env.config) {
                    self.state.runtime.metrics.observe_queue_wait(
                        permit.class().unwrap_or(request.class),
                        waited.as_secs_f64(),
                    );
                }
                self.state
                    .queries
                    .mark_started(log_id, permit.group(), queued_ns);
                Ok(if returns_rows {
                    permit
                } else {
                    permit.without_result_caps()
                })
            }
            Err(error) => {
                self.state.queries.record_unadmitted_row(log_id, &error);
                Err(error)
            }
        }
    }

    /// Stores on a row what its query, and the command it runs for, used so far.
    fn note_used(&self, log_id: &str, env: &QueryEnv) {
        let used = match super::ran::command_uses() {
            Some(statement) if !Arc::ptr_eq(&statement, &env.used) => {
                env.used.snapshot_with(&statement)
            }
            _ => env.used.snapshot(),
        };
        self.state.queries.set_used(log_id, used);
    }

    /// Begins the `system.queries` row of a query and waits for its admission permit. A caller
    /// that is about to change something (a write replacing files) takes the permit first and
    /// passes it on, so a refused or cancelled query has changed nothing. `fallback` is the class the
    /// admission request gets when the env has none (a DataFrame or Connect plan, not SQL text).
    pub(crate) async fn admit_query(
        &self,
        env: &QueryEnv,
        exempt: bool,
        fallback: krishiv_sql::StatementClass,
    ) -> Result<Admitted, KrishivError> {
        // The policy of the query's own configuration snapshot, passed to its row (no shared slot).
        // A query a command runs for itself (an `INSERT`'s write) has no statement: it is the command's.
        // A statement of a script is listed under its own text, not the script's (which `env` carries).
        let command = super::ran::command_statement(env.text.is_some());
        let (text, class) = match &command {
            Some(c) => (Some(&*c.text), Some(c.class)),
            None => (env.text.as_deref(), env.statement_class),
        };
        // An unlisted read's id names its memory pool only: every update of an absent row is a no-op.
        let log_id = if self.unlisted && exempt {
            self.state.queries.unlisted_id()
        } else {
            self.state.queries.begin_as(
                crate::system::TextPolicy::from_config(&env.config),
                text,
                class,
                self.operation_id(),
                self.trace_now(),
            )?
        };
        crate::action::note_row(&log_id);
        // The request tags join the row's tags at once, so a queued query shows them too.
        self.stamp_row(&log_id);
        *env.row.lock().unwrap_or_else(PoisonError::into_inner) = Some(log_id.clone());
        // Analysis and the write checks are done by now: what the query read and writes.
        self.note_used(&log_id, env);
        // The command's listed run: a failure of it is this row, and the statement gets no refused row.
        if let Some(row) = command.as_ref().and_then(|c| c.row.as_ref()) {
            *row.lock().unwrap_or_else(PoisonError::into_inner) = Some(log_id.clone());
        }
        // Before the wait, so a queued query is work too.
        let work = self.state.runtime.begin_work();
        let permit = self
            .admit(&log_id, env, exempt, fallback)
            .await?
            .with_run(krishiv_exec::query_run(&self.state.runtime.executor))
            .with_work(work);
        Ok(Admitted::new(Arc::clone(&self.state), log_id, permit))
    }

    /// The engine's metrics snapshot: the folded series of ended queries
    /// plus the gauges read now. Query series appear only when
    /// `krishiv.metrics.enabled` was true as the queries ran. Only queries
    /// that reached execution are counted: statements that fail in parsing,
    /// analysis or an access check are not.
    ///
    /// ```
    /// let session = krishiv_session::Session::new()?;
    /// let snapshot = session.metrics();
    /// assert!(snapshot.gauges.iter().any(|g| g.name == "krishiv.build.info"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn metrics(&self) -> MetricsSnapshot {
        self.state.runtime.metrics.snapshot()
    }
}
