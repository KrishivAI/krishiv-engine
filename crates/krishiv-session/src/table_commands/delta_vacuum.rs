// SPDX-License-Identifier: Apache-2.0
//! `VACUUM` of a Delta table (design `0.4-delta-D1.md` §3.2 "Session"): the target, the settings and
//! the query it runs under; the work is `krishiv_connectors_delta::vacuum`.
//!
//! It deletes files, so it asks for `Modify`, as `DELETE` does. It answers one nullable string column
//! `path`: the table's root, or with `DRY RUN` every path the run would delete.

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use krishiv_common::config::Config;
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_connectors_delta::vacuum::retention::RetentionConf;
use krishiv_connectors_delta::vacuum::{Sorter, VacuumOutcome, VacuumRequest, vacuum};
use krishiv_plan::{LocalRelation, LogicalPlan, PlanNode, ReadSource};
use krishiv_sql::ast::{DeltaVacuum, VacuumKind};

use super::delta_target::is_missing_delta;
use super::*;

const OPERATION: &str = "VACUUM";
const RETENTION_CHECK_CONF: &str = "spark.databricks.delta.retentionDurationCheck.enabled";
const IGNORE_WINDOW_CONF: &str = "spark.databricks.delta.vacuum.retentionWindowIgnore.enabled";
const LITE_CONF: &str = "spark.databricks.delta.vacuum.lite.enabled";
const LOGGING_CONF: &str = "spark.databricks.delta.vacuum.logging.enabled";
const PARALLEL_DELETE_CONF: &str = "spark.databricks.delta.vacuum.parallelDelete.enabled";
/// Removals in flight with [`PARALLEL_DELETE_CONF`]; one without it, as delta-spark.
const PARALLEL_DELETES: usize = 16;

/// The boolean setting `key`, `None` when unset.
///
/// # Errors
/// A value that is neither `true` nor `false`: these settings decide which files are deleted, so a
/// misspelt one is never read as a default.
fn flag(config: &Config, key: &str) -> Result<Option<bool>, KrishivError> {
    let Some(text) = crate::conf::get(config, key) else {
        return Ok(None);
    };
    let value = text.trim();
    if value.eq_ignore_ascii_case("true") {
        Ok(Some(true))
    } else if value.eq_ignore_ascii_case("false") {
        Ok(Some(false))
    } else {
        Err(krishiv_common::error::InvalidConfValueTypeMismatch {
            conf_name: key.to_owned(),
            conf_value: text,
            conf_type: "boolean".to_owned(),
        }
        .into())
    }
}

/// What `v` asks for under the settings of `config` (everything but the sorter).
fn request(v: &DeltaVacuum, config: &Config) -> Result<VacuumRequest, KrishivError> {
    let lite = match v.kind {
        Some(VacuumKind::Lite) => true,
        Some(VacuumKind::Full) => false,
        None => flag(config, LITE_CONF)?.unwrap_or(false),
    };
    let retain_hours = match &v.retain {
        None => None,
        // The parser keeps only a number that converts.
        Some(r) => Some(r.hours().ok_or_else(|| {
            crate::session::internal(format!("the VACUUM retention {} is not a number", r.text))
        })?),
    };
    Ok(VacuumRequest {
        retain_hours,
        dry_run: v.dry_run,
        lite,
        retention: RetentionConf {
            check: flag(config, RETENTION_CHECK_CONF)?.unwrap_or(true),
            ignore_window: flag(config, IGNORE_WINDOW_CONF)?.unwrap_or(true),
        },
        logging: flag(config, LOGGING_CONF)?,
        delete_concurrency: if flag(config, PARALLEL_DELETE_CONF)?.unwrap_or(false) {
            PARALLEL_DELETES
        } else {
            1
        },
        ..VacuumRequest::default()
    })
}

impl Session {
    /// `VACUUM target [LITE | FULL] [RETAIN n HOURS] [DRY RUN]`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for `USING INVENTORY`; a setting that is not a boolean; the
    /// target's errors ([`Self::delta_command_table`]); `DELTA_TABLE_ONLY_OPERATION` where there is
    /// no Delta table; the materialized views cannot be read, before anything is deleted; the run's
    /// ([`vacuum`]).
    pub(crate) async fn exec_delta_vacuum(
        &self,
        v: &DeltaVacuum,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        if v.inventory.is_some() {
            return Err(KrishivUnsupportedFeature {
                feature: "VACUUM ... USING INVENTORY".to_owned(),
            }
            .into());
        }
        let mut request = request(v, &env.config)?;
        let target = self
            .delta_command_table(
                &v.target,
                OPERATION,
                Privilege::Modify,
                StatementClass::Write,
                env,
            )
            .await?;
        let running = self.start_command_query(env, StatementClass::Write).await?;
        let ran = async {
            let table = env
                .catalog
                .delta
                .open(&target.source, target.name.clone())
                .await
                .map_err(|e| {
                    if is_missing_delta(&e) {
                        target.not_delta(OPERATION)
                    } else {
                        e
                    }
                })?;
            // The path was opened after the access check: a link put there in between would
            // point the deletes at a directory nobody was asked about.
            if let Some(authorized) = &target.authorized
                && table.engine().local_dir() != Some(authorized.as_path())
            {
                return Err(internal(format!(
                    "{} moved after its access check; VACUUM deleted nothing",
                    authorized.display()
                )));
            }
            // A view reads its source's changes since the version it recorded, whatever `RETAIN` says.
            if let Some(views) = self.runtime().mv_store() {
                let id = table.snapshot().table_configuration().metadata().id();
                request.floors = crate::mv::upkeep::history_floors(&*views, id)?;
            }
            request.sorter = Some(Sorter::new(
                Arc::clone(&self.state.runtime.executor),
                Arc::clone(running.context()),
                Some(self.command_spill(env)?),
            ));
            vacuum(&table, &request).await
        }
        .await;
        running.finish(ran.as_ref().err());
        self.path_rows(match ran? {
            VacuumOutcome::DryRun(paths) => paths,
            VacuumOutcome::Done { path, .. } => vec![path],
        })
    }

    /// A frame of the nullable string column `path`, in the order given. Not a plan of literals: a
    /// `DRY RUN` names as many paths as the run would delete.
    fn path_rows(&self, paths: Vec<String>) -> Result<DataFrame, KrishivError> {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "path",
            arrow_schema::DataType::Utf8,
            true,
        )]));
        let column: ArrayRef = Arc::new(StringArray::from_iter_values(paths));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column])
            .map_err(|e| crate::session::internal(format!("the rows of VACUUM: {e}")))?;
        // Held once in the session's relation store, as a local relation is.
        let (schema, records) =
            crate::carrier::as_views(&crate::carrier::canonical_schema(schema), vec![batch])?;
        let rows: u64 = records.iter().map(|b| b.num_rows() as u64).sum();
        let bytes: u64 = records
            .iter()
            .map(|b| b.get_array_memory_size() as u64)
            .sum();
        let batches: Vec<krishiv_types::batch::Batch> = records
            .into_iter()
            .map(krishiv_types::batch::Batch::new)
            .collect();
        let lease = self.state.relations.insert(&schema, &batches)?;
        Ok(DataFrame::new(
            self.clone(),
            Arc::new(LogicalPlan::new(PlanNode::Read(ReadSource::Local(
                LocalRelation::from_lease(schema, &lease, rows, bytes),
            )))),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(sql: &str) -> DeltaVacuum {
        let options = krishiv_sql::ParserOptions {
            delta_grammar: true,
            ..krishiv_sql::ParserOptions::default()
        };
        match krishiv_sql::parse_statement(sql, &options).unwrap() {
            krishiv_sql::ast::Statement::DeltaCommand(krishiv_sql::ast::DeltaCommand::Vacuum(
                v,
            )) => v,
            other => panic!("{other:?}"),
        }
    }

    fn conf(pairs: &[(&str, &str)]) -> Config {
        let mut c = Config::new();
        for (k, v) in pairs {
            c.set(k, v).unwrap();
        }
        c
    }

    #[test]
    fn the_settings_fill_what_the_statement_leaves_open() {
        let r = request(&parsed("VACUUM t"), &conf(&[])).unwrap();
        assert!(!r.lite && !r.dry_run && r.retain_hours.is_none() && r.logging.is_none());
        assert_eq!(r.retention, RetentionConf::default());
        assert_eq!(r.delete_concurrency, 1);

        let all = conf(&[
            (LITE_CONF, "true"),
            (RETENTION_CHECK_CONF, "FALSE"),
            (IGNORE_WINDOW_CONF, "false"),
            (LOGGING_CONF, "false"),
            (PARALLEL_DELETE_CONF, "true"),
        ]);
        let r = request(&parsed("VACUUM t RETAIN 1.5 HOURS DRY RUN"), &all).unwrap();
        assert!(r.lite && r.dry_run);
        assert_eq!(r.retain_hours, Some(1.5));
        assert!(!r.retention.check && !r.retention.ignore_window);
        assert_eq!(r.logging, Some(false));
        assert_eq!(r.delete_concurrency, PARALLEL_DELETES);
        // The statement's own word wins.
        assert!(!request(&parsed("VACUUM t FULL"), &all).unwrap().lite);
        assert!(request(&parsed("VACUUM t LITE"), &conf(&[])).unwrap().lite);
    }

    #[test]
    fn a_setting_that_is_not_a_boolean_stops_the_statement() {
        for key in [RETENTION_CHECK_CONF, IGNORE_WINDOW_CONF, LITE_CONF] {
            let e = request(&parsed("VACUUM t"), &conf(&[(key, "maybe")])).unwrap_err();
            assert!(e.to_string().contains(key), "{e}");
        }
    }
}
