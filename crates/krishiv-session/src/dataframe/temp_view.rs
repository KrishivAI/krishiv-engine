// SPDX-License-Identifier: Apache-2.0
//! `DataFrame`'s temporary views (`createTempView` and its three siblings). A child of `dataframe`
//! so that it reads the frame's private fields and keeps `dataframe.rs` under the file-size limit
//! (`cargo xtask file-size`).

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{AnalyzedPlan, TableColumn};
use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode, ReadSource};
use krishiv_types::Metadata;

use super::DataFrame;
use crate::catalog::TempTable;
use crate::session::{QueryEnv, Session};

impl DataFrame {
    /// The frame of `plan` over `session`, keeping the temporary views it reads: an invalid
    /// frame when they cannot be kept.
    pub(crate) fn over_temp_views(session: Session, plan: Arc<LogicalPlan>) -> Self {
        DataFrame::new(session.clone(), Arc::clone(&plan))
            .freeze_temp_reads()
            .unwrap_or_else(|e| DataFrame::invalid(session, plan, e))
    }

    /// This frame keeping the temporary views its plan reads, as they are now
    /// ([`crate::catalog::frozen_reads`]): what `Session::table` and `Session::sql` return.
    pub(crate) fn freeze_temp_reads(mut self) -> Result<Self, KrishivError> {
        if self.invalid.is_some() {
            return Ok(self);
        }
        let case_sensitive = self.session.query_env().analysis.conf.case_sensitive;
        let reads = crate::catalog::freeze_reads(
            &self.session.state.catalog,
            &self.plan,
            case_sensitive,
            self.session.session_qualifier(),
        )?;
        for read in reads {
            self.keep.push(read);
        }
        Ok(self)
    }

    /// `plan` as the analysis in `env` reads it: a temporary view replaced or dropped since the
    /// frame was made is read as it was.
    pub(super) fn plan_over_frozen_reads(
        &self,
        plan: &Arc<LogicalPlan>,
        env: &QueryEnv,
    ) -> Result<Arc<LogicalPlan>, KrishivError> {
        crate::catalog::thaw(
            &self.session.state.catalog,
            plan,
            &crate::catalog::frozen_reads(&self.keep),
            env.analysis.conf.case_sensitive,
        )
    }

    /// Registers this DataFrame as the temporary view `name`, replacing any
    /// table or view of that name (PySpark's `createOrReplaceTempView`).
    /// A view over a read by path lists its files again at every query;
    /// any other view inlines its plan as a subquery wherever it is read.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let e = futures::executor::block_on(s.table("t").create_or_replace_temp_view("v")).unwrap_err();
    /// assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis errors, and `KRISHIV_RESERVED_TEMP_VIEW_NAME` when `name`
    /// starts with the reserved snapshot prefix `` `__krishiv_snapshot_` ``
    /// or the cache prefix `` `__krishiv_cache_` `` (in any letter case),
    /// which [`crate::Session::sql`] cannot spell either.
    pub async fn create_or_replace_temp_view(&self, name: &str) -> Result<(), KrishivError> {
        self.temp_view(name, false, true, false).await
    }

    /// As [`Self::create_or_replace_temp_view`], but the view keeps the unresolved query, as SQL
    /// `CREATE VIEW` does: a read sees the tables as they are then, not as they are now. The
    /// frame must read no temporary view and name its tables in full.
    ///
    /// # Errors
    /// As [`Self::create_or_replace_temp_view`].
    pub(crate) async fn create_or_replace_following_view(
        &self,
        name: &str,
    ) -> Result<(), KrishivError> {
        self.temp_view(name, false, true, true).await
    }

    /// Registers this frame as the temporary view `name` (PySpark's `createTempView`). It fails with
    /// `TEMP_TABLE_OR_VIEW_ALREADY_EXISTS` when the view exists.
    ///
    /// # Errors
    /// As [`Self::create_or_replace_temp_view`], and `TEMP_TABLE_OR_VIEW_ALREADY_EXISTS`.
    pub async fn create_temp_view(&self, name: &str) -> Result<(), KrishivError> {
        self.temp_view(name, false, false, false).await
    }

    /// Registers this frame as the global temporary view `global_temp.name`, kept in this
    /// session's catalog, as `CREATE GLOBAL TEMPORARY VIEW` keeps it (PySpark's `createGlobalTempView`). It
    /// fails with `TEMP_TABLE_OR_VIEW_ALREADY_EXISTS` when the view exists.
    ///
    /// # Errors
    /// As [`Self::create_or_replace_temp_view`], and `TEMP_TABLE_OR_VIEW_ALREADY_EXISTS`.
    pub async fn create_global_temp_view(&self, name: &str) -> Result<(), KrishivError> {
        self.temp_view(name, true, false, false).await
    }

    /// Registers this frame as the global temporary view `global_temp.name`, replacing one of that
    /// name (PySpark's `createOrReplaceGlobalTempView`).
    ///
    /// # Errors
    /// As [`Self::create_or_replace_temp_view`].
    pub async fn create_or_replace_global_temp_view(&self, name: &str) -> Result<(), KrishivError> {
        self.temp_view(name, true, true, false).await
    }

    /// The name Spark Connect's `create_dataframe_view` registers for `name`, quoted for the
    /// `create_*temp_view` methods. Its planner reads a table identifier of one or two parts and
    /// `CreateViewCommand` keeps the last one, so `db.v` is the view `v` (Spark 4.2.0 and 4.3.0
    /// run). A DataFrame of a classic session refuses `db.v` instead. For the Connect server.
    ///
    /// # Errors
    /// `_LEGACY_ERROR_TEMP_1321` for a name that does not parse or has more than two parts.
    #[doc(hidden)]
    pub fn connect_view_name(&self, name: &str) -> Result<String, KrishivError> {
        let invalid = || {
            KrishivError::from(krishiv_common::error::LegacyErrorTemp1321 {
                view_name: name.to_owned(),
            })
        };
        let parts = krishiv_sql::parse_multipart_identifier(name, &self.session.query_env().parser)
            .map_err(|_| invalid())?
            .parts;
        match parts.as_slice() {
            [view] | [_, view] => Ok(krishiv_common::names::quote_parts(std::slice::from_ref(
                &view.value,
            ))),
            _ => Err(invalid()),
        }
    }

    async fn temp_view(
        &self,
        name: &str,
        global: bool,
        replace: bool,
        follow: bool,
    ) -> Result<(), KrishivError> {
        // ON-E1: a read-only session changes nothing, its own temporary views included, as
        // `CREATE TEMPORARY VIEW` is refused there.
        if self.session.is_restricted() {
            return Err(self
                .session
                .refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        if global {
            // Every session of the server sees it.
            self.session
                .refuse_app(krishiv_sql::StatementClass::Ddl, "a global temporary view")?;
        }
        let (df, name) = (self.clone(), name.to_owned());
        self.session
            .on_executor(async move { df.temp_view_here(&name, global, replace, follow).await })
            .await
    }

    /// Whether `analyzed` (this frame's analysis) is registered in the relation cache.
    async fn persisted(&self, analyzed: &krishiv_plan::analyzer::AnalyzedPlan) -> bool {
        self.session.register_pending_caches().await;
        self.session.state.cache.would_substitute(analyzed)
    }

    async fn temp_view_here(
        &self,
        view: &str,
        global: bool,
        replace: bool,
        follow: bool,
    ) -> Result<(), KrishivError> {
        // Spark parses the name as a multipart identifier: a parse failure is
        // `_LEGACY_ERROR_TEMP_1321`, more than one part is
        // `TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS`, and backquotes are stripped.
        let parts = krishiv_sql::parse_multipart_identifier(view, &self.session.query_env().parser)
            .map_err(|_| {
                KrishivError::from(krishiv_common::error::LegacyErrorTemp1321 {
                    view_name: view.to_owned(),
                })
            })?
            .parts;
        let [part] = parts.as_slice() else {
            return Err(krishiv_common::error::TempViewNameTooManyNameParts {
                actual_name: view.to_owned(),
            }
            .into());
        };
        let view = part.value.as_str();
        if crate::catalog::is_unwritable_view_name(view) {
            return Err(crate::catalog::reserved_temp_view_name(view));
        }
        let key = if global {
            crate::catalog::global_key(view)
        } else {
            view.to_owned()
        };
        let name = key.as_str();
        // Spark analyzes the view's plan first: its errors come first.
        let analysis = self.analysis().await?;
        // After the analysis, as Spark: a bad query is reported before an existing name.
        // The catalog tests again as it publishes, so of two concurrent creates one fails.
        let case_sensitive = self.session.query_env().analysis.conf.case_sensitive;
        let only_new = !replace;
        let taken = || -> KrishivError {
            let shown = if global {
                crate::catalog::taken_global_name(view, case_sensitive)
            } else {
                format!("`{view}`")
            };
            krishiv_common::error::TempTableOrViewAlreadyExists {
                relation_name: shown,
            }
            .into()
        };
        if !replace && self.session.state.catalog.exists(name, case_sensitive) {
            return Err(taken());
        }
        let columns: Vec<TableColumn> =
            crate::char_write::refuse_indeterminate_schema(&analysis.analyzed)?
                .output
                .iter()
                .map(|c| TableColumn::new(c.name.clone(), c.data_type.clone(), c.nullable))
                .collect();
        if follow {
            let table = TempTable::sql_view(
                Arc::clone(&self.plan),
                columns,
                None,
                krishiv_types::Collation::UTF8_BINARY,
            );
            if !self.session.state.catalog.put_with_pins(
                name,
                table,
                Vec::new(),
                only_new,
                case_sensitive,
            ) {
                return Err(taken());
            }
            self.session.state.cache.forget_view(view, case_sensitive);
            return Ok(());
        }
        // A view over files keeps listing them: files added or changed
        // later show up in the next query. A global view is no such file table: the readers
        // find a file table by its bare name, and a global view is read as `global_temp.v`,
        // so it keeps the analyzed plan like any other view (QA2-8). Nor is a persisted read: its
        // view keeps the frame's plan, so its reads match the cache entry, as Spark's view over a
        // persisted frame reads the cached data. A LeRobot read is no file table either
        // (no file format is named `lerobot`): its view keeps the expanded plan. Nor is a JDBC load:
        // its view is expanded and analyzed again by each query, so the access policy is asked each time.
        #[cfg(feature = "jdbc")]
        let of_server = matches!(&self.plan.node,
            PlanNode::Read(ReadSource::Files { format, .. }) if crate::jdbc_write::handles(format));
        #[cfg(not(feature = "jdbc"))]
        let of_server = false;
        if !global
            && !of_server
            && !crate::lerobot::holds_lerobot(&self.plan)
            && let PlanNode::Read(source @ ReadSource::Files { .. }) = &self.plan.node
            && !self.persisted(&analysis.analyzed).await
        {
            let files = TempTable::Files {
                source: source.clone(),
                columns,
                known: false,
                permanent: false,
                partitions: Some(Default::default()),
            };
            if !self.session.state.catalog.put_with_pins(
                name,
                files,
                Vec::new(),
                only_new,
                case_sensitive,
            ) {
                return Err(taken());
            }
            self.session.state.cache.forget_view(view, case_sensitive);
            return Ok(());
        }
        // Any other view snapshots its input: the analyzed plan is stored,
        // with the temporary tables it reads pinned under hidden names, so
        // a view built from itself reads the old definition, as in Spark.
        // (SQL `CREATE VIEW` keeps the unresolved query instead, so it
        // follows the tables it reads.)
        let (expanded, pins, new_pins) = crate::catalog::pin_temp_tables(
            &self.session.state.catalog,
            analysis.analyzed.plan.root(),
            analysis.env.analysis.conf.case_sensitive,
            global,
        )?;
        let table = TempTable::View {
            plan: keep_metadata(expanded, &analysis.analyzed),
            columns,
            pins,
            text: None,
            // A query that reads the view runs its observed nodes: it completes the same
            // observations. Published with the entry, under the same lock.
            keeps: crate::catalog::ViewKeeps(
                self.observation_handles_with(&analysis.env.observers),
            ),
            binding: None,
            collation: krishiv_types::Collation::UTF8_BINARY,
        };
        if !self.session.state.catalog.put_with_pins(
            name,
            table,
            new_pins,
            only_new,
            case_sensitive,
        ) {
            return Err(taken());
        }
        self.session.state.cache.forget_view(view, case_sensitive);
        Ok(())
    }
}

/// `plan` with each output column's field metadata written back onto it: the analyzed plan a
/// view stores has none (`WithMetadata` is erased when it is resolved).
///
/// A commented `CHAR(n)` / `VARCHAR(n)` column is left alone, since given metadata replaces the
/// declared type, and so is a repeated name, which `WithColumns` cannot address.
fn keep_metadata(plan: Arc<LogicalPlan>, analyzed: &AnalyzedPlan) -> Arc<LogicalPlan> {
    let output = &analyzed.output;
    let columns: Vec<_> = output
        .iter()
        .zip(&analyzed.output_metadata)
        .zip(&analyzed.output_declared)
        .filter(|((column, metadata), declared)| {
            let only_comment = metadata.as_map().keys().all(|k| k == Metadata::COMMENT);
            !metadata.is_empty()
                && !(only_comment && declared.is_some())
                && output
                    .iter()
                    .filter(|other| other.name.eq_ignore_ascii_case(&column.name))
                    .count()
                    == 1
        })
        .map(|((column, metadata), _)| {
            let quoted = format!("`{}`", column.name.replace('`', "``"));
            let value = ExprNode::WithMetadata {
                expr: Arc::new(crate::functions::col(&quoted).expr),
                metadata: metadata.clone(),
            };
            (column.name.clone(), Arc::new(Expr::new(value)))
        })
        .collect();
    if columns.is_empty() {
        return plan;
    }
    Arc::new(LogicalPlan::new(PlanNode::WithColumns {
        input: plan,
        columns,
    }))
}
