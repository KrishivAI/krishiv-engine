// SPDX-License-Identifier: Apache-2.0
//! The engine's refresher: a full recompute in this process, committed as one Iceberg snapshot.
//!
//! A refresh runs the member's query as the pipeline's owner and replaces the whole table with
//! its rows. The commit carries the member's mark ([`mark_id`]) and the next epoch, so a commit
//! that is tried again is not made twice. With a durable pipeline catalog the epochs of a server
//! start at its term, above those of every server before it, and a server that was replaced is
//! refused before the query runs: what it still commits after that is below the epoch of the new
//! one, so a table never goes back to the older rows. The table must exist, in a declared catalog that takes
//! writes, without a `NOT NULL` column; both are checked before the query runs. The owner's right
//! to modify the table is asked again at each refresh, before the table is loaded. The rows are
//! held in memory, charged to the session's pool, until the commit, which drops what the caches
//! hold of the table. The query reads its sources and never a cached result, and a resource
//! group's result caps do not stop it.
//!
//! Streaming tables and sinks go to the runner of streaming flows (`flows.rs`), which empties a table through
//! [`empty`] before its flows start from nothing.
//!
//! Refused as unsupported: definitions that came over Connect, and tables of the session catalog.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError, KrishivMvTableMetadataUnsupported};
use krishiv_exec::mv_table::{
    MvCommit, MvTarget, SinkCommit, SinkFence, SinkMark, TableCheck, commit_overwrite,
};
use krishiv_memory::MemoryPool;
use krishiv_plan::analyzer::{Privilege, Securable, TableIdent};
use krishiv_types::StructType;
use sha2::{Digest as _, Sha256};

use super::analysis::{self, Form};
use super::diff::quoted;
use super::record::{Member, StoredDefinition, StoredFormat, StoredKind};
use super::run::{RefreshJob, RefreshKind, Refresher, case_sensitive, stored_request};
use super::work::OpenWork;
use crate::DataFrame;
use crate::rows_reservation::RowsReservation;

/// Computes a member again in full, whatever kind of refresh it needs.
pub(super) struct FullRefresher;

impl Refresher for FullRefresher {
    fn effective(
        &self,
        member: &Member,
        planned: RefreshKind,
    ) -> (RefreshKind, Option<&'static str>) {
        match planned {
            RefreshKind::Incremental if member.kind == StoredKind::MaterializedView => {
                (RefreshKind::Full, Some("full_recompute_only"))
            }
            other => (other, None),
        }
    }

    #[cfg(feature = "streaming")]
    fn check<'a>(&'a self, job: RefreshJob<'a>) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move { super::flows::check(&job).await })
    }

    fn refresh<'a>(&'a self, job: RefreshJob<'a>) -> BoxFuture<'a, Result<String, KrishivError>> {
        Box::pin(async move {
            if job.member.kind != StoredKind::MaterializedView {
                return stream(job).await;
            }
            let mut work = OpenWork::begin(&job.session.state.runtime, job.run)?;
            work.start();
            let mut unanswered = false;
            let refreshed = refresh(job, &mut unanswered).await;
            if !unanswered {
                work.settle();
            }
            refreshed
        })
    }

    #[cfg(feature = "streaming")]
    fn start_streams<'a>(
        &'a self,
        job: RefreshJob<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn super::run::Streams>, KrishivError>> {
        Box::pin(async move { super::flows::start(&job).await })
    }
}

/// Runs the flows of a streaming table or a sink over what their sources have now.
#[cfg(feature = "streaming")]
async fn stream(job: RefreshJob<'_>) -> Result<String, KrishivError> {
    super::flows::refresh(&job).await
}

#[cfg(not(feature = "streaming"))]
async fn stream(_job: RefreshJob<'_>) -> Result<String, KrishivError> {
    Err(super::unsupported(
        "streaming tables and sinks in a build without the streaming feature",
    ))
}

/// A member's table, open for the commit of `epoch`.
struct Opened {
    target: MvTarget,
    mark: SinkMark,
    epoch: u64,
}

async fn open(
    session: &crate::Session,
    pipeline: &str,
    member: &Member,
) -> Result<Opened, KrishivError> {
    let target = session.declared_mv_sink(&member.ident).await?;
    let mark = SinkMark::new(mark_id(pipeline, &member.ident), "0".to_owned())?;
    let newest = target.sink.newest_own_commit(&mark).await?;
    // After the epoch is read: a server that takes over later begins above every epoch this one could have read.
    let term = match session.state.runtime.catalog_store.pipeline_tenure() {
        Some(tenure) => {
            tenure.check().await?;
            tenure.term()
        }
        None => 0,
    };
    let epoch = next_epoch(newest.map(|c| c.epoch), term)
        .ok_or_else(|| internal("the refresh epochs of a dataset are used up".to_owned()))?;
    Ok(Opened {
        target,
        mark,
        epoch,
    })
}

impl Opened {
    /// Replaces the table's rows with `rows` and returns the version that holds them. `unanswered` is set while the
    /// table may take the commit after this ended.
    async fn commit(
        self,
        session: &crate::Session,
        member: &Member,
        fence: Option<SinkFence>,
        schema: SchemaRef,
        rows: Vec<RecordBatch>,
        unanswered: &mut bool,
    ) -> Result<String, KrishivError> {
        let mut commit = MvCommit::new(self.mark, self.epoch, BTreeMap::new());
        if let Some(fence) = fence {
            commit = commit.with_fence(fence);
        }
        let sink = self.target.sink.as_ref();
        *unanswered = true;
        let done = commit_overwrite(sink, &commit, &self.target.table_id, schema, rows).await;
        *unanswered = done.is_err();
        // As after the other write paths. Also after an error: the catalog may have taken the commit.
        session
            .state
            .cache
            .invalidate_table(&member.ident.join("."));
        match done? {
            SinkCommit::Committed { version } => Ok(format!("{version:?}")),
            SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) => {
                Err(KrishivMvTableMetadataUnsupported {
                    mv_name: quoted(&member.ident),
                    change: change.to_string(),
                }
                .into())
            }
            other => {
                // A newer server's commit is found here too, as a replay or as a newer epoch: then this server was replaced.
                if let Some(tenure) = session.state.runtime.catalog_store.pipeline_tenure() {
                    tenure.check().await?;
                }
                Err(internal(format!(
                    "the refresh of {} was not committed: {other:?}",
                    quoted(&member.ident)
                )))
            }
        }
    }
}

/// Takes every row out of a streaming table whose flows start from nothing. The commit carries the run's token, so a
/// server whose run was replaced cannot empty the table below the newer one.
#[cfg(feature = "streaming")]
pub(super) async fn empty(
    session: &crate::Session,
    run: &super::run_record::RunRecord,
    member: &Member,
) -> Result<(), KrishivError> {
    let mut work = OpenWork::begin(&session.state.runtime, run)?;
    work.start();
    let mut unanswered = false;
    let emptied = empty_table(session, run, member, &mut unanswered).await;
    if !unanswered {
        work.settle();
    }
    emptied
}

#[cfg(feature = "streaming")]
async fn empty_table(
    session: &crate::Session,
    run: &super::run_record::RunRecord,
    member: &Member,
    unanswered: &mut bool,
) -> Result<(), KrishivError> {
    let opened = open(session, &run.pipeline_id, member).await?;
    let fence = match &run.writer {
        Some(writer) => Some(SinkFence::new(
            opened.mark.clone(),
            Some(&run.pipeline_id),
            Some(writer.token),
            opened.epoch,
        )?),
        None => None,
    };
    let none = session
        .table(&crate::catalog::quote_parts(&member.ident))
        .limit(0)
        .refreshing()
        .internal();
    let (schema, rows, _reservation) = rows(&none, None, true, &session.state.memory).await?;
    let version = opened
        .commit(session, member, fence, schema, rows, unanswered)
        .await?;
    tracing::info!(
        target: "krishiv::pipelines",
        run = %run.run_id,
        dataset = %quoted(&member.ident),
        version,
        "emptied a streaming table whose flows start from nothing"
    );
    Ok(())
}

/// `unanswered` is set while the table may take the commit after this ended.
async fn refresh(job: RefreshJob<'_>, unanswered: &mut bool) -> Result<String, KrishivError> {
    let RefreshJob {
        session: owner,
        run,
        member,
        deployment,
        kind,
        storage: _,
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
    // A session of its own: the settings and temporary views of one member are not the next's.
    let session = owner.deploy_session(
        Arc::clone(&owner.state.runtime.catalog_store),
        owner.state.principal.as_ref().clone(),
        Arc::clone(&owner.state.policy),
    );
    let members = &request.graph.members;
    let df =
        analysis::prepare_definition(&session, members, &graph, definition, Form::Batch).await?;
    let df = df.refreshing().internal();
    let analysis = df.action_analysis().await?;
    crate::access::refuse_guarded_write(&session, &analysis.analyzed)?;
    // Opened before the query runs, so a table that takes no writes fails at once.
    let opened = open(&session, &deployment.pipeline_id, member).await?;
    let epoch = opened.epoch;
    // Held until the commit: the rows stay charged while they are written.
    let (schema, rows, _reservation) =
        rows(&df, spec.schema.as_ref(), sensitive, &session.state.memory).await?;
    let version = opened
        .commit(&session, member, None, schema, rows, unanswered)
        .await?;
    let refresh = crate::session::job_uuid();
    tracing::info!(
        target: "krishiv::pipelines",
        run = %run.run_id,
        dataset = %quoted(&member.ident),
        refresh = %refresh,
        epoch,
        ?kind,
        version,
        "refreshed a pipeline dataset in full"
    );
    Ok(refresh)
}

/// The epoch after `newest`, and at least the first of `term`. A catalog restored from an older state can have a term
/// below the epochs its tables hold; those still count on.
fn next_epoch(newest: Option<u64>, term: u64) -> Option<u64> {
    let first = u64::from(u32::try_from(term).ok()?) << 32;
    Some(newest.unwrap_or(0).checked_add(1)?.max(first))
}

/// Asks again what the deploy asked: the right may be revoked since, or the owner another.
pub(super) async fn may_modify(
    owner: &crate::Session,
    member: &Member,
) -> Result<(), KrishivError> {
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

/// Refuses a materialized view this refresher does not compute.
fn check(member: &Member) -> Result<(), KrishivError> {
    if !matches!(member.source, Some(StoredDefinition::Sql(_))) {
        return Err(super::unsupported(
            "refreshing a pipeline dataset whose query is not SQL text",
        ));
    }
    check_table(member)
}

/// Refuses a dataset whose table takes no commits with a mark.
pub(super) fn check_table(member: &Member) -> Result<(), KrishivError> {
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
/// another one for each member. A UUID in form, as the mark needs. The runner of flows names a flow's checkpoint
/// folder the same way, with the flow's name after the member's.
pub(super) fn mark_id(pipeline: &str, member: &[String]) -> String {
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
    fn an_epoch_is_after_the_newest_one_and_within_the_term() {
        assert_eq!(next_epoch(None, 0), Some(1));
        assert_eq!(next_epoch(Some(7), 0), Some(8));
        assert_eq!(next_epoch(None, 3), Some(3 << 32));
        // The newest one is of the server before, and then of this one.
        assert_eq!(next_epoch(Some((2 << 32) + 9), 3), Some(3 << 32));
        assert_eq!(next_epoch(Some(3 << 32), 3), Some((3 << 32) + 1));
        // A catalog restored from an older state.
        assert_eq!(next_epoch(Some((8 << 32) + 4), 3), Some((8 << 32) + 5));
        assert_eq!(next_epoch(Some(u64::MAX), 3), None);
        assert_eq!(next_epoch(None, 1 << 32), None);
    }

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
