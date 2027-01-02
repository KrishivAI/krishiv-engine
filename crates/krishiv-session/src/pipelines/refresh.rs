// SPDX-License-Identifier: Apache-2.0
//! The engine's refresher: a full recompute in this process, committed as one Iceberg snapshot.
//!
//! A refresh runs the member's query as the pipeline's owner and replaces the whole table with
//! its rows. The commit carries the member's mark ([`mark_id`]) and the next epoch, so a commit
//! that is tried again is not made twice. The table must exist, in a declared catalog that takes
//! writes, without a `NOT NULL` column; both are checked before the query runs. The owner's right
//! to modify the table is asked again at each refresh, before the table is loaded. The rows are
//! held in memory, charged to the session's pool, until the commit, which drops what the caches
//! hold of the table. The query reads its sources and never a cached result, and a resource
//! group's result caps do not stop it.
//!
//! The dataset's checks ([`checks`]) run over the rows the query gave, in the dataset's columns,
//! before the commit: a failed `fail` check ends the refresh with the table as it was, and `drop`
//! leaves its failing rows out. The query is not run again for them.
//!
//! Refused as unsupported: streaming tables, sinks, definitions that came over Connect, and
//! tables of the session catalog.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError, KrishivMvTableMetadataUnsupported};
use krishiv_exec::mv_table::{MvCommit, SinkCommit, SinkMark, TableCheck, commit_overwrite};
use krishiv_memory::MemoryPool;
use krishiv_plan::analyzer::{Privilege, Securable, TableIdent};
use krishiv_types::StructType;
use sha2::{Digest as _, Sha256};

use super::analysis;
use super::checks::{self, CheckContext, CheckDef, CheckRun, Checked};
use super::diff::quoted;
use super::record::{Member, StoredDefinition, StoredFormat, StoredKind};
use super::run::{RefreshJob, RefreshKind, Refresher, case_sensitive, stored_request};
use crate::DataFrame;
use crate::rows_reservation::RowsReservation;

/// Computes a member again in full, whatever kind of refresh it needs.
pub(super) struct FullRefresher;

impl Refresher for FullRefresher {
    fn effective(
        &self,
        _member: &Member,
        planned: RefreshKind,
    ) -> (RefreshKind, Option<&'static str>) {
        match planned {
            RefreshKind::Incremental => (RefreshKind::Full, Some("full_recompute_only")),
            other => (other, None),
        }
    }

    fn refresh<'a>(&'a self, job: RefreshJob<'a>) -> BoxFuture<'a, Result<String, KrishivError>> {
        Box::pin(refresh(job))
    }
}

async fn refresh(job: RefreshJob<'_>) -> Result<String, KrishivError> {
    let RefreshJob {
        session: owner,
        run,
        member,
        deployment,
        kind,
    } = job;
    check(member)?;
    may_modify(owner, member).await?;
    let sensitive = case_sensitive(owner, deployment);
    let request = stored_request(deployment)?;
    let graph = analysis::lower_graph(owner, &request, sensitive).await?;
    let found = deployment
        .members
        .iter()
        .position(|m| m.ident == member.ident)
        .and_then(|index| {
            let (_, definition) = graph.of_member(index).next()?;
            Some((request.graph.members.get(index)?, definition))
        });
    let Some((spec, definition)) = found else {
        return Err(internal(format!(
            "{} has no definition",
            quoted(&member.ident)
        )));
    };
    let dataset = spec.name.join(".");
    // From the record: the request made from it has only what the analysis reads.
    let checks = checks::declared(&dataset, &member.options.table_properties, false)?;
    // A session of its own: the settings and temporary views of one member are not the next's.
    let session = owner.deploy_session(
        Arc::clone(&owner.state.runtime.catalog_store),
        owner.state.principal.as_ref().clone(),
        Arc::clone(&owner.state.policy),
    );
    let df =
        analysis::prepare_definition(&session, &request.graph.members, &graph, definition).await?;
    let df = df.refreshing().internal();
    let analysis = df.action_analysis().await?;
    crate::access::refuse_guarded_write(&session, &analysis.analyzed)?;
    // Opened before the query runs, so a table that takes no writes fails at once.
    let target = session.declared_mv_sink(&member.ident).await?;
    let mark = SinkMark::new(
        mark_id(&deployment.pipeline_id, &member.ident),
        "0".to_owned(),
    )?;
    let epoch = target
        .sink
        .newest_own_commit(&mark)
        .await?
        .map_or(0, |c| c.epoch)
        .checked_add(1)
        .ok_or_else(|| internal("the refresh epochs of a dataset are used up".to_owned()))?;
    let context = CheckContext::new(&dataset, &run.run_id);
    // Held until the commit: the rows stay charged while they are written.
    let (schema, rows, _reservation) = checked_rows(
        &session,
        &df,
        context,
        &checks,
        spec.schema.as_ref(),
        sensitive,
    )
    .await?;
    let commit = MvCommit::new(mark, epoch, BTreeMap::new());
    let sink = target.sink.as_ref();
    let done = commit_overwrite(sink, &commit, &target.table_id, schema, rows).await;
    // As after the other write paths. Also after an error: the catalog may have taken the commit.
    session
        .state
        .cache
        .invalidate_table(&member.ident.join("."));
    let version = match done? {
        SinkCommit::Committed { version } => version,
        SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) => {
            return Err(KrishivMvTableMetadataUnsupported {
                mv_name: quoted(&member.ident),
                change: change.to_string(),
            }
            .into());
        }
        other => {
            return Err(internal(format!(
                "the refresh of {} was not committed: {other:?}",
                quoted(&member.ident)
            )));
        }
    };
    let refresh = crate::session::job_uuid();
    tracing::info!(
        target: "krishiv::pipelines",
        run = %run.run_id,
        dataset = %quoted(&member.ident),
        refresh = %refresh,
        epoch,
        ?kind,
        ?version,
        "refreshed a pipeline dataset in full"
    );
    Ok(refresh)
}

/// Asks again what the deploy asked: the right may be revoked since, or the owner another.
async fn may_modify(owner: &crate::Session, member: &Member) -> Result<(), KrishivError> {
    let [catalog, namespace, name] = member.ident.as_slice() else {
        return Err(internal(format!(
            "{} is not a table of a catalog",
            quoted(&member.ident)
        )));
    };
    let table = Securable::Table(TableIdent {
        catalog: catalog.clone(),
        namespace: vec![namespace.clone()],
        name: name.clone(),
    });
    super::deploy::require(owner, &table, Privilege::Modify).await
}

/// The rows of `df` that the dataset's checks let through, as [`rows`] gives them.
///
/// The query runs once and the checks read the rows it gave, so the rows that are written are the
/// rows that were checked, also when a source changes meanwhile or the query is not deterministic.
///
/// # Errors
/// `KRISHIV_PIPELINE_CHECK_FAILED` when a `fail` check has a failing row, and the errors of the
/// checks and of the query.
async fn checked_rows(
    session: &crate::Session,
    df: &DataFrame,
    context: CheckContext<'_>,
    checks: &[CheckDef],
    declared: Option<&StructType>,
    sensitive: bool,
) -> Result<(SchemaRef, Vec<RecordBatch>, RowsReservation), KrishivError> {
    let memory = &session.state.memory;
    let (schema, found, reservation) = rows(df, declared, sensitive, memory).await?;
    if checks.is_empty() {
        return Ok((schema, found, reservation));
    }
    let input = session
        .batches_frame(Arc::clone(&schema), &found)?
        .refreshing()
        .internal();
    match checks::apply_held(input, context, checks).await? {
        Checked::Failed(failed) => {
            log_checks(context, &failed.checks);
            Err(failed.error)
        }
        Checked::Passed(passed) => {
            log_checks(context, &passed.checks);
            if !passed.checks.iter().any(CheckRun::leaves_rows_out) {
                return Ok((schema, found, reservation));
            }
            let kept = rows(&passed.rows, None, sensitive, memory).await?;
            // The rows the query gave are charged until both copies of them are freed.
            drop(passed);
            drop(found);
            drop(reservation);
            Ok(kept)
        }
    }
}

/// Logs what each check of a refresh counted. Never a row value or the check's expression.
fn log_checks(context: CheckContext<'_>, checks: &[CheckRun]) {
    for check in checks {
        tracing::info!(
            target: "krishiv::pipelines",
            run = %context.run_id,
            dataset = %context.dataset,
            check = %check.name,
            action = ?check.action,
            passed = check.passed,
            failed = check.failed,
            "checked the rows of a pipeline dataset"
        );
    }
}

/// Refuses a member this refresher does not compute.
fn check(member: &Member) -> Result<(), KrishivError> {
    if member.kind != StoredKind::MaterializedView {
        return Err(super::unsupported(
            "refreshing a pipeline's streaming tables and sinks",
        ));
    }
    if !matches!(member.source, Some(StoredDefinition::Sql(_))) {
        return Err(super::unsupported(
            "refreshing a pipeline dataset whose query is not SQL text",
        ));
    }
    let stored = member
        .ident
        .first()
        .is_some_and(|c| c == crate::catalog::CATALOG);
    if stored || member.format != Some(StoredFormat::Iceberg) {
        return Err(super::unsupported(
            "refreshing a pipeline dataset that is not an Iceberg table of a declared catalog",
        ));
    }
    Ok(())
}

/// The query id of a member's commits: the same in every run and version of its pipeline, and
/// another one for each member. A UUID in form, as the mark needs.
fn mark_id(pipeline: &str, member: &[String]) -> String {
    let mut hash = Sha256::new();
    for part in std::iter::once(pipeline).chain(member.iter().map(String::as_str)) {
        hash.update(part.len().to_le_bytes());
        hash.update(part);
    }
    let hex: String = hash
        .finalize()
        .iter()
        .take(16)
        .map(|b| format!("{b:02x}"))
        .collect();
    let mut id = String::with_capacity(36);
    for (i, digit) in hex.chars().enumerate() {
        if matches!(i, 8 | 12 | 16 | 20) {
            id.push('-');
        }
        id.push(digit);
    }
    id
}

/// The rows of `df` with the `declared` columns in their order, else its own, every column nullable.
async fn rows(
    df: &DataFrame,
    declared: Option<&StructType>,
    case_sensitive: bool,
    memory: &Arc<dyn MemoryPool>,
) -> Result<(SchemaRef, Vec<RecordBatch>, RowsReservation), KrishivError> {
    let found = df.schema().await?;
    let names: Vec<&str> = match declared {
        Some(schema) => schema
            .fields()
            .iter()
            .map(krishiv_types::StructField::name)
            .collect(),
        None => found.fields().iter().map(|f| f.name().as_str()).collect(),
    };
    let mut columns = Vec::with_capacity(names.len());
    let mut fields: Vec<FieldRef> = Vec::with_capacity(names.len());
    for name in names {
        let column = found
            .fields()
            .iter()
            .position(|f| analysis::same_name(f.name(), name, case_sensitive));
        let Some((column, field)) = column.and_then(|i| Some((i, found.fields().get(i)?))) else {
            return Err(super::unsupported(
                "a declared dataset column that its query does not give",
            ));
        };
        columns.push(column);
        fields.push(nullable(&Arc::new(field.as_ref().clone().with_name(name))));
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, found.metadata().clone()));
    let mut reservation = RowsReservation::new(memory);
    let mut rows = Vec::new();
    let mut stream = df.execute_stream().await?;
    while let Some(batch) = stream.next().await {
        let batch = batch?
            .project(&columns)
            .map_err(|e| internal(format!("cannot order a dataset's columns: {e}")))?;
        let columns = batch
            .columns()
            .iter()
            .zip(schema.fields())
            .map(|(column, field)| arrow_cast::cast(column, field.data_type()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| internal(format!("cannot make a dataset's column nullable: {e}")))?;
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns)
            .map_err(|e| internal(format!("cannot build a dataset's rows: {e}")))?;
        reservation.reserve(batch.get_array_memory_size())?;
        rows.push(batch);
    }
    Ok((schema, rows, reservation))
}

/// `field` and every field inside it as nullable, except a map's key.
fn nullable(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(nullable).collect()),
        DataType::List(item) => DataType::List(nullable(item)),
        DataType::LargeList(item) => DataType::LargeList(nullable(item)),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(nullable(item), *size),
        DataType::Map(entries, sorted) => DataType::Map(map_entries(entries), *sorted),
        other => other.clone(),
    };
    Arc::new(Field::new(field.name(), data_type, true).with_metadata(field.metadata().clone()))
}

/// A map's entries: the entry struct and the key stay required.
fn map_entries(entries: &FieldRef) -> FieldRef {
    let DataType::Struct(fields) = entries.data_type() else {
        return Arc::clone(entries);
    };
    let fields: Fields = fields
        .iter()
        .enumerate()
        .map(|(i, f)| if i == 0 { Arc::clone(f) } else { nullable(f) })
        .collect();
    Arc::new(
        entries
            .as_ref()
            .clone()
            .with_data_type(DataType::Struct(fields)),
    )
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use krishiv_memory::{MemoryConfig, TreePool};

    use super::*;
    use crate::Session;

    #[test]
    fn a_refresh_charges_its_rows_and_stops_at_the_memory_limit() {
        let session = Session::new().unwrap();
        let pool = |limit| -> Arc<dyn MemoryPool> {
            TreePool::new(&MemoryConfig {
                limit: Some(limit),
                quantum: 1,
                spill_scratch_reserve: 0,
                resident_guard: false,
                ..MemoryConfig::default()
            })
        };
        let df = block_on(session.sql("SELECT id FROM range(10000)")).unwrap();
        let roomy = pool(64 << 20);
        let (_, batches, reservation) = block_on(rows(&df, None, false, &roomy)).unwrap();
        let held: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        assert!(held > 0 && roomy.reserved() >= held, "the rows are charged");
        drop(reservation);
        assert_eq!(roomy.reserved(), 0);

        let tiny = pool(1 << 10);
        assert!(block_on(rows(&df, None, false, &tiny)).is_err());
        assert_eq!(
            tiny.reserved(),
            0,
            "a refused refresh gives its memory back"
        );
    }
}
