// SPDX-License-Identifier: Apache-2.0
//! Session methods that plan an analyzed query: listing and opening its files, optimizing, the physical plan.

use krishiv_exec::planner::MemoryTarget;

use super::*;

/// The most times a plan is optimized again after key counts proved a new key
/// (each move a proven key allows may ask for another dimension's key).
const KEY_ROUNDS: usize = 3;

/// Now, as microseconds since the epoch.
fn query_start_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or_default()
}

/// The query start of each plan made, with the address of its session's state (the tests that
/// compare the clocks of one statement's queries).
#[cfg(test)]
pub(crate) static PLAN_STARTS: std::sync::Mutex<Vec<(usize, i64)>> =
    std::sync::Mutex::new(Vec::new());

/// What a plan is made for.
#[derive(Clone, Copy, Debug, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent switches, named at each use"
)]
struct PlanFor {
    /// Also every optimizer rule application that changed the plan.
    trace: bool,
    /// Statistics and planning hints are withheld.
    withheld: bool,
    /// The plan is shown, never run.
    inspected: bool,
    /// Scans that decide once run user code to do so.
    decisions: bool,
    /// Aggregates may be answered from table metadata (`krishiv.optimizer.metadataAnswers`).
    answers: bool,
    /// A sort under a limit also orders by its remaining columns (`krishiv_optimizer::ivm::total_order`).
    total_order: bool,
}

/// The configuration a plan is optimized and planned under: `config`, with
/// every optimization feature (`krishiv.plan.v1`, ADR 0040) that not every
/// worker of the scheduler reads switched off (`readers`:
/// [`krishiv_exec::Scheduler::reader_features`]; `None` reads every feature).
/// A rolling upgrade then runs the equivalent plan an older worker reads
/// instead of failing. Only planning sees the copy: `SET` and
/// `spark.conf.get` keep showing the user's configuration.
fn planning_config(
    config: &Arc<Config>,
    readers: Option<Vec<String>>,
) -> Result<Arc<Config>, KrishivError> {
    let Some(ids) = readers else {
        return Ok(Arc::clone(config));
    };
    let reader = krishiv_plan_codec::ReaderFeatures::only(
        ids.iter()
            .filter_map(|id| krishiv_plan_codec::Feature::from_id(id)),
    );
    if krishiv_plan_codec::masked_features(&reader).is_empty() {
        return Ok(Arc::clone(config));
    }
    Ok(Arc::new(krishiv_plan_codec::masked_config(
        config, &reader,
    )?))
}

impl Session {
    /// Whether every worker of the scheduler reads `feature`: for a plan field that no
    /// configuration switches off, which is then left out of the plan.
    pub(crate) fn every_worker_reads(&self, feature: krishiv_plan_codec::Feature) -> bool {
        self.state
            .runtime
            .scheduler
            .reader_features()
            .is_none_or(|ids| ids.iter().any(|id| id == feature.id()))
    }

    /// This session with its query start and its configuration fixed (now, unless they are
    /// already): the queries of one statement read one clock, so `current_timestamp()` holds for the
    /// same rows in each, and a `SET` or `RESET` of another query of the session while the statement
    /// runs changes none of them: not the branch a table is read from or written to, the time zone,
    /// ANSI mode or the case rule.
    pub(crate) fn at_one_start(&self) -> Self {
        let mut fixed = self.clone();
        fixed.query_start = Some(self.query_start.unwrap_or_else(query_start_micros));
        fixed.settings = Some(self.statement_settings());
        fixed
    }

    /// [`Self::at_one_start`] for a statement that reads its target in several queries and then writes
    /// it. Take it, and the query environment from it, before the statement's access check: a `SET`
    /// that lands during the check would otherwise move some of the reads to another branch.
    pub(crate) fn fixed_for(&self, statement: &Statement) -> Option<Self> {
        matches!(
            statement,
            Statement::Delete(_) | Statement::Update(_) | Statement::Merge(_)
        )
        .then(|| self.at_one_start())
    }

    /// The statement's fixed configuration, else the session's as it is now.
    pub(crate) fn statement_settings(&self) -> crate::conf::StatementSettings {
        self.settings
            .clone()
            .unwrap_or_else(|| self.state.conf.statement_settings())
    }

    /// The configuration a query of this handle reads, and its version.
    pub(crate) fn query_settings(&self) -> (Arc<krishiv_common::config::Config>, u64) {
        let settings = self.statement_settings();
        (settings.query, settings.version)
    }

    /// The keys that are set, with no default of the session's Spark profile.
    pub(crate) fn set_settings(&self) -> Arc<krishiv_common::config::Config> {
        match &self.settings {
            Some(fixed) => Arc::clone(&fixed.set),
            None => self.state.conf.snapshot(),
        }
    }

    /// `frame`, which a statement made [`Self::at_one_start`], on this session, its clock and its
    /// configuration.
    pub(crate) fn hand_back(&self, mut frame: crate::DataFrame) -> crate::DataFrame {
        frame.session = self.clone();
        frame
    }

    /// The physical plan of `analyzed`, once the files it scans are
    /// listed and their footers read.
    pub(crate) async fn physical(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
    ) -> Result<(Plan, Planned), KrishivError> {
        let (optimized, physical, _) = self
            .physical_with(
                analyzed,
                env,
                PlanFor {
                    decisions: true,
                    ..PlanFor::default()
                },
            )
            .await?;
        Ok((optimized, physical))
    }

    /// As [`Self::physical`] for a query that only reads: its aggregates may be answered from table
    /// metadata. A statement that writes uses [`Self::physical`], so that it scans what its
    /// commit's conflict check must know it read.
    pub(crate) async fn physical_read(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
    ) -> Result<(Plan, Planned), KrishivError> {
        let (optimized, physical, _) = self
            .physical_with(
                analyzed,
                env,
                PlanFor {
                    decisions: true,
                    answers: true,
                    ..PlanFor::default()
                },
            )
            .await?;
        Ok((optimized, physical))
    }

    /// As [`Self::physical_read`] for a materialized view's recompute: which of the rows tied at a
    /// limit it keeps depends on the rows alone, as in a refresh from changes.
    pub(crate) async fn physical_refresh(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
    ) -> Result<(Plan, Planned), KrishivError> {
        let (optimized, physical, _) = self
            .physical_with(
                analyzed,
                env,
                PlanFor {
                    decisions: true,
                    answers: true,
                    total_order: true,
                    ..PlanFor::default()
                },
            )
            .await?;
        Ok((optimized, physical))
    }

    /// As [`Self::physical`] for a plan that is only inspected (EXPLAIN,
    /// estimates): a recursive CTE is not run and reads as an empty table.
    pub(crate) async fn physical_inspected(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
    ) -> Result<(Plan, Planned), KrishivError> {
        // A plan that is shown shows the queries of its definer views (P3-T062 §2.4).
        self.authorize_shown_definer_reads(analyzed).await?;
        let (optimized, physical, _) = self
            .physical_with(
                analyzed,
                env,
                PlanFor {
                    inspected: true,
                    decisions: true,
                    answers: true,
                    ..PlanFor::default()
                },
            )
            .await?;
        Ok((optimized, physical))
    }

    /// As [`Self::physical_inspected`] for a plan that only feeds a number or a list
    /// (`DataFrame::warnings`, `DataFrame::estimate`): no scan that decides once runs user code.
    /// `reads` is as in [`Self::physical_read`]: false for the source of a write.
    pub(crate) async fn physical_counted(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
        reads: bool,
    ) -> Result<(Plan, Planned), KrishivError> {
        self.authorize_shown_definer_reads(analyzed).await?;
        let (optimized, physical, _) = self
            .physical_with(
                analyzed,
                env,
                PlanFor {
                    inspected: true,
                    answers: reads,
                    ..PlanFor::default()
                },
            )
            .await?;
        Ok((optimized, physical))
    }

    /// As [`Self::physical_inspected`] (the plan is only shown, never run);
    /// with `trace`, also every optimizer rule application that changed the
    /// plan (`EXPLAIN VERBOSE`).
    pub(crate) async fn physical_traced(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
        trace: bool,
    ) -> Result<(Plan, Planned, Vec<krishiv_optimizer::RuleStep>), KrishivError> {
        self.authorize_shown_definer_reads(analyzed).await?;
        self.physical_with(
            analyzed,
            env,
            PlanFor {
                trace,
                inspected: true,
                decisions: true,
                answers: true,
                ..PlanFor::default()
            },
        )
        .await
    }

    /// As [`Self::physical_inspected`] with every table's statistics and planning hints withheld
    /// and no distinct-value samples taken (P3 PR-14d): the plan a principal without `Select`
    /// may see, whose shape does not depend on the data.
    pub(crate) async fn physical_withheld(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
    ) -> Result<(Plan, Planned), KrishivError> {
        self.authorize_shown_definer_reads(analyzed).await?;
        let (optimized, physical, _) = self
            .physical_with(
                analyzed,
                env,
                PlanFor {
                    withheld: true,
                    inspected: true,
                    ..PlanFor::default()
                },
            )
            .await?;
        Ok((optimized, physical))
    }

    /// As [`Self::physical`] for a plan made only to find the first scan (the row-level probe): no
    /// scan that decides once runs user code.
    pub(crate) async fn physical_probe(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
    ) -> Result<(Plan, Planned), KrishivError> {
        let (optimized, physical, _) = self
            .physical_with(analyzed, env, PlanFor::default())
            .await?;
        Ok((optimized, physical))
    }

    /// What `env`'s memory estimates are for: the target it asked for, else the session's task
    /// slots with its effective memory limit (design 4.3).
    pub(crate) fn memory_target(&self, env: &QueryEnv) -> MemoryTarget {
        env.memory_target.unwrap_or_else(|| {
            let limit = self.state.memory.effective_limit();
            MemoryTarget::new(
                self.state.runtime.executor.parallelism(),
                limit.and_then(|l| u64::try_from(l).ok()),
            )
        })
    }

    /// The physical plan of a streaming query, whose leaf is its source. Nothing is read to make it:
    /// no file is listed, no key counted and no scalar function of the user run ahead.
    #[cfg(feature = "streaming")]
    pub(crate) fn physical_stream(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
    ) -> Result<PhysicalPlan, KrishivError> {
        krishiv_plan::analyzer::refuse_unplannable(analyzed.plan.root())?;
        krishiv_plan::analyzer::refuse_kept_for_stream(analyzed.plan.root())?;
        let optimized = krishiv_optimizer::optimize_stream(&analyzed.plan)?;
        let tables =
            Arc::clone(&env.catalog) as Arc<dyn krishiv_exec::planner::TableProviderResolver>;
        let cx = PlanningContext::new(tables, Arc::clone(&env.config))
            .with_query_start(self.query_start.unwrap_or_else(query_start_micros))
            .with_sample_salt(env.sample_salt)
            .with_user(self.state.principal.name.as_str())
            .with_udfs(Arc::clone(&self.state.udfs))
            .with_inspection(false)
            .with_spark_version(self.state.profile.kernel_version());
        self.state.planner.plan(&optimized, &cx)
    }

    /// A plan made to run adds its planning time to the query's clock (`system.queries.planning_ns`,
    /// MODES-2); one only inspected (EXPLAIN, estimates) does not, nor does a planning that fails.
    async fn physical_with(
        &self,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
        PlanFor {
            trace,
            withheld,
            inspected,
            decisions,
            answers,
            total_order,
        }: PlanFor,
    ) -> Result<(Plan, Planned, Vec<krishiv_optimizer::RuleStep>), KrishivError> {
        let began = std::time::Instant::now();
        let start = self.query_start.unwrap_or_else(query_start_micros);
        #[cfg(test)]
        PLAN_STARTS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((Arc::as_ptr(&self.state) as usize, start));
        // Of the plan as analyzed: before the cache or the file-metadata binding rewrite it.
        if !inspected && !env.command_rows {
            env.planning
                .set_shape(krishiv_plan::plan_shape_hash(&analyzed.plan));
        }
        // A metric-view read no aggregate rewrote, or a `measure(..)` left over, is analyzable but
        // never plannable (design note `P3-metric-views.md` §4).
        krishiv_plan::analyzer::refuse_unplannable(analyzed.plan.root())?;
        // Nor is a stream, by a batch action (`EXPLAIN` included, as in Spark).
        krishiv_plan::analyzer::check_batch(analyzed.plan.root())?;
        // A recursive CTE runs as an operator of the physical plan; the
        // session only tells each loop how many rows its readers need.
        let limited;
        let analyzed = if crate::recursion::has_loop(analyzed.plan.root()) {
            limited = crate::recursion::push_limits(analyzed)?;
            &limited
        } else {
            analyzed
        };
        // `input_file_name()` and the block functions read the file of the rows, after the cache substituted
        // its snapshots (whose rows have no file).
        let bound;
        let analyzed = match krishiv_plan::analyzer::bind_input_files(&analyzed.plan, &|s| {
            env.catalog.scan_file_metadata(s)
        })? {
            Some(plan) => {
                bound = analyzed.clone().with_plan(plan);
                &bound
            }
            None => analyzed,
        };
        if crate::conf::get(&env.config, "spark.sql.crossJoin.enabled")
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("false"))
        {
            krishiv_optimizer::check_cartesian_products(&analyzed.plan)?;
        }
        // A planning that fails or is cancelled clears the samples' reads it kept.
        let held = env.io.clear_held_unless_bound();
        // A planning that fails or is dropped leaves no footers with the tables.
        let _release = ReleaseFooters(&env.catalog);
        let tables = if withheld {
            env.catalog
                .open_files_unsampled(analyzed.plan.root())
                .await?;
            env.catalog
                .open_connectors(
                    analyzed.plan.root(),
                    &self.state.connectors,
                    krishiv_common::experimental::is_enabled(&env.config, "connectorSdk"),
                )
                .await?;
            crate::explain::withheld::resolver(
                Arc::clone(&env.catalog) as Arc<dyn krishiv_exec::planner::TableProviderResolver>
            )
        } else {
            // Only a plan that is run keeps its samples' reads for its scan; its query
            // clears them when it ends (an inspected or probe plan would hold them for
            // as long as its analysis lives).
            env.catalog
                .open_files(analyzed.plan.root(), !inspected && decisions)
                .await?;
            env.catalog
                .open_connectors(
                    analyzed.plan.root(),
                    &self.state.connectors,
                    krishiv_common::experimental::is_enabled(&env.config, "connectorSdk"),
                )
                .await?;
            // The tables are open: which version each read of the query gets, for its `finished` event.
            if !inspected {
                env.used
                    .set_identities(env.catalog.read_identities(analyzed.plan.root()));
            }
            Arc::clone(&env.catalog) as Arc<dyn krishiv_exec::planner::TableProviderResolver>
        };
        let stats = ProviderStatistics(Arc::clone(&tables));
        let config = planning_config(&env.config, self.state.runtime.scheduler.reader_features())?;
        let optimize = || {
            if trace {
                krishiv_optimizer::optimize_traced_with_udfs(
                    &analyzed.plan,
                    &stats,
                    &self.state.udfs,
                    &config,
                )
            } else {
                krishiv_optimizer::optimize_with_udfs(
                    &analyzed.plan,
                    &stats,
                    &self.state.udfs,
                    &config,
                )
                .map(|p| (p, Vec::new()))
            }
        };
        // Key counts (design P2b A5 (d)): the optimizer asks for the keys it
        // could use; with `krishiv.optimizer.discoverKeys` on they are
        // counted and, when one is proven, the plan is optimized again. A
        // move a proven key allows can make another dimension a candidate
        // whose key is asked for only then (TPC-DS q39: `item` once
        // `warehouse` moved), so this repeats while a round proves a key, at
        // most `KEY_ROUNDS` times; a key is counted once (`FileTable`'s
        // facts), so each round counts only keys no round asked before. A
        // withheld plan never counts: it must not depend on the data, and its
        // providers record no request.
        if !withheld {
            env.catalog.clear_key_requests();
        }
        let (mut optimized, mut steps) = optimize()?;
        // One budget for every round's counts (`discoverKeys.timeout` is per query).
        let mut key_deadline = None;
        for _ in 0..KEY_ROUNDS {
            // Boxed: the count's future would deepen every caller's (layout depth).
            if withheld || !Box::pin(env.catalog.discover_keys(&mut key_deadline)).await {
                break;
            }
            (optimized, steps) = optimize()?;
        }
        if total_order {
            // Last: the columns left to order by are those of the optimized sort's input.
            optimized = Plan::try_new(krishiv_optimizer::ivm::total_order(optimized.root())?)?;
        }
        let cx = PlanningContext::new(tables, Arc::clone(&config))
            .with_query_start(start)
            .with_sample_salt(env.sample_salt)
            .with_user(self.state.principal.name.as_str())
            .with_udfs(Arc::clone(&self.state.udfs))
            .with_inspection(inspected)
            .with_spark_version(self.state.profile.kernel_version())
            .with_decisions(decisions)
            .with_metadata_answers(answers)
            .with_memory_target(self.memory_target(env));
        // Planning recurses on a `krishiv-deep` thread this worker joins, and a data source's
        // `decide` may run user code there: tell the runtime the worker is blocked so its core
        // goes to another task (a one-thread executor would otherwise stall every other query).
        let plan = || self.state.planner.plan(&optimized, &cx);
        // `krishiv-deep` threads lose the action's task-local: hand its cancellation handle on.
        let plan = || match crate::action::cancel_handle() {
            Some(handle) => krishiv_common::stack::with_inherited(handle, plan),
            None => plan(),
        };
        let physical = if tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        {
            tokio::task::block_in_place(plan)?
        } else {
            plan()?
        };
        // The admission request's estimate, only for a controller that reads it.
        if !withheld && self.state.admission.uses_estimate() {
            env.catalog.set_estimate(crate::explain::estimate_of(
                &optimized,
                &physical,
                &env.catalog,
                self.memory_target(env),
            ));
        }
        // Spark logs what analysis and planning ignore (hints) as
        // warnings; `DataFrame::warnings` returns them too.
        for w in analyzed.warnings.iter().chain(physical.warnings()) {
            tracing::warn!(target: "krishiv::session::warnings", "{w}");
        }
        if !inspected {
            env.planning.add(began.elapsed());
        }
        // The run's from here (`Session::start_query` guards them up to its query's bind).
        held.bound();
        let planned = Planned {
            plan: physical,
            _footers: env.catalog.take_footers(),
        };
        Ok((optimized, planned, steps))
    }
}

/// A physical plan and the footers its file tables were opened with. The plan is data: its scans
/// are built when it runs, and find the footers as long as this is held. Keep it until the run
/// started (then the scans hold them), or with its rows when the plan builds scans as it runs
/// ([`Self::hold`]); dropped without a run, nothing keeps them.
pub(crate) struct Planned {
    plan: PhysicalPlan,
    _footers: Vec<Arc<krishiv_io::MetadataPins>>,
}

impl Planned {
    /// The plan `f` makes of this one, with the same footers.
    pub(crate) fn map(self, f: impl FnOnce(PhysicalPlan) -> PhysicalPlan) -> Self {
        Self {
            plan: f(self.plan),
            ..self
        }
    }

    /// `stream` keeping the footers until it is dropped: for a plan that builds scans while it
    /// runs (a recursive CTE, once a round), not only when the run starts.
    pub(crate) fn hold(self, stream: RecordBatchStream) -> RecordBatchStream {
        let footers = self._footers;
        if footers.is_empty() {
            return stream;
        }
        Box::pin(stream.inspect(move |_| {
            let _held = &footers;
        }))
    }

    /// [`Self::map`] with an `f` that can fail.
    pub(crate) fn try_map<E>(
        self,
        f: impl FnOnce(PhysicalPlan) -> Result<PhysicalPlan, E>,
    ) -> Result<Self, E> {
        Ok(Self {
            plan: f(self.plan)?,
            ..self
        })
    }
}

impl std::ops::Deref for Planned {
    type Target = PhysicalPlan;

    fn deref(&self) -> &PhysicalPlan {
        &self.plan
    }
}

/// Drops the footers the catalog's tables still own: none after a planning that succeeded.
struct ReleaseFooters<'a>(&'a crate::catalog::QueryCatalog);

impl Drop for ReleaseFooters<'_> {
    fn drop(&mut self) {
        drop(self.0.take_footers());
    }
}

#[cfg(test)]
mod tests;
