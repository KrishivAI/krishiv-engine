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
//! The rows that fail a `quarantine` check replace those of the table `<dataset>__quarantine` of
//! the same namespace, which must exist too. That commit has a mark and an epoch of its own and is
//! made before the dataset's. A refresh that ends between the two leaves the dataset as it was,
//! beside the newer quarantine table. The next refresh that succeeds replaces both tables with the
//! rows of one run of the query, each row in one of them, also when a source changed meanwhile.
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
use krishiv_exec::mv_table::{
    MvCommit, MvTarget, SinkCommit, SinkMark, TableCheck, TableVersion, commit_overwrite,
};
use krishiv_memory::MemoryPool;
use krishiv_plan::analyzer::{Privilege, Securable, TableIdent};
use krishiv_types::StructType;
use sha2::{Digest as _, Sha256};

use super::checks::{self, CheckContext, CheckDef, CheckRun, Checked};
use super::diff::quoted;
use super::record::{Member, StoredDefinition, StoredFormat, StoredKind};
use super::run::{RefreshJob, RefreshKind, Refresher, case_sensitive, stored_request};
use super::{DatasetName, analysis};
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
    may_modify(owner, &member.ident).await?;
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
    let checks = checks::checks_from_properties(&dataset, &member.options.table_properties, false)?;
    let quarantine = checks::quarantine_table(&member.ident, &checks);
    if let Some(table) = &quarantine {
        may_modify(owner, table).await?;
    }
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
    let target = Target::open(&session, &deployment.pipeline_id, &member.ident).await?;
    let quarantine = match &quarantine {
        Some(table) => Some(Target::open(&session, &deployment.pipeline_id, table).await?),
        None => None,
    };
    let context = CheckContext::new(&dataset, &run.run_id);
    // Held until the commit: the rows stay charged while they are written.
    let (passed, quarantined) = checked_rows(
        &session,
        &df,
        context,
        &checks,
        spec.schema.as_ref(),
        sensitive,
    )
    .await?;
    match (quarantine, quarantined) {
        // First: a row left out of the dataset is always in the quarantine table.
        (Some(table), Some(rows)) => {
            table.replace(&session, rows).await?;
        }
        (None, None) => {}
        _ => return Err(internal(format!("{dataset} has no quarantine table"))),
    }
    let epoch = target.epoch;
    let version = target.replace(&session, passed).await?;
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
async fn may_modify(owner: &crate::Session, ident: &DatasetName) -> Result<(), KrishivError> {
    let [catalog, namespace, name] = ident.as_slice() else {
        return Err(internal(format!(
            "{} is not a table of a catalog",
            quoted(ident)
        )));
    };
    let table = Securable::Table(TableIdent {
        catalog: catalog.clone(),
        namespace: vec![namespace.clone()],
        name: name.clone(),
    });
    super::deploy::require(owner, &table, Privilege::Modify).await
}

/// Rows held in memory, charged to the session's pool until they are dropped.
struct HeldRows {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    reservation: RowsReservation,
}

/// A table a refresh replaces, and the commit it makes there.
struct Target<'a> {
    ident: &'a DatasetName,
    table: MvTarget,
    mark: SinkMark,
    epoch: u64,
}

impl<'a> Target<'a> {
    async fn open(
        session: &crate::Session,
        pipeline: &str,
        ident: &'a DatasetName,
    ) -> Result<Self, KrishivError> {
        let table = session.declared_mv_sink(ident).await?;
        let mark = SinkMark::new(mark_id(pipeline, ident), "0".to_owned())?;
        let epoch = table
            .sink
            .newest_own_commit(&mark)
            .await?
            .map_or(0, |c| c.epoch)
            .checked_add(1)
            .ok_or_else(|| internal("the refresh epochs of a dataset are used up".to_owned()))?;
        Ok(Self {
            ident,
            table,
            mark,
            epoch,
        })
    }

    /// Replaces the table's rows with `rows` in one commit, and returns the version it made.
    async fn replace(
        self,
        session: &crate::Session,
        rows: HeldRows,
    ) -> Result<TableVersion, KrishivError> {
        let HeldRows {
            schema,
            batches,
            reservation,
        } = rows;
        let commit = MvCommit::new(self.mark, self.epoch, BTreeMap::new());
        let (sink, id) = (self.table.sink.as_ref(), &self.table.table_id);
        let done = commit_overwrite(sink, &commit, id, schema, batches).await;
        drop(reservation);
        // As after the other write paths. Also after an error: the catalog may have taken the
        // commit.
        session.state.cache.invalidate_table(&self.ident.join("."));
        match done? {
            SinkCommit::Committed { version } => Ok(version),
            SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) => {
                Err(KrishivMvTableMetadataUnsupported {
                    mv_name: quoted(self.ident),
                    change: change.to_string(),
                }
                .into())
            }
            other => Err(internal(format!(
                "the refresh of {} was not committed: {other:?}",
                quoted(self.ident)
            ))),
        }
    }
}

/// The temporary view the checks read the rows under, in the refresh's own session.
const CHECKED_ROWS: &str = "__pipeline_checked_rows";

/// The rows of `df` that the dataset's checks let through, as [`rows`] gives them, and with a
/// `quarantine` check the rows it holds back. Both are in memory before either table is written.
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
) -> Result<(HeldRows, Option<HeldRows>), KrishivError> {
    let memory = &session.state.memory;
    let found = rows(df, declared, sensitive, memory).await?;
    if checks.is_empty() {
        return Ok((found, None));
    }
    session.register_batches(
        CHECKED_ROWS,
        Arc::clone(&found.schema),
        found.batches.clone(),
    )?;
    let input = session.table(CHECKED_ROWS).refreshing().internal();
    match checks::apply_held(input, context, checks).await? {
        Checked::Failed(failed) => {
            log_checks(context, &failed.checks);
            Err(failed.error)
        }
        Checked::Passed(passed) => {
            log_checks(context, &passed.checks);
            let quarantined = match &passed.quarantined {
                Some(held_back) => Some(rows(held_back, None, sensitive, memory).await?),
                None => None,
            };
            if passed.checks.iter().any(CheckRun::leaves_rows_out) {
                let kept = rows(&passed.rows, None, sensitive, memory).await?;
                Ok((kept, quarantined))
            } else {
                Ok((found, quarantined))
            }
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
) -> Result<HeldRows, KrishivError> {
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
    Ok(HeldRows {
        schema,
        batches: rows,
        reservation,
    })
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
        let found = block_on(rows(&df, None, false, &roomy)).unwrap();
        let sizes = found.batches.iter().map(RecordBatch::get_array_memory_size);
        let held: usize = sizes.sum();
        assert!(held > 0 && roomy.reserved() >= held, "the rows are charged");
        drop(found);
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
