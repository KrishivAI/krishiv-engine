// SPDX-License-Identifier: Apache-2.0
//! `df.writeStream.format("postgresql")`: a streaming query into a `PostgreSQL` table (features `jdbc` and
//! `streaming`).
//!
//! [`prepare`] refuses what needs no server to be refused and asks for the rights, before anything is dialled. The
//! server is first dialled by the sink's `recover`, which the engine calls before the first task: only then is the
//! query's id known, and which run of it this is. A failure there is a failure to start.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, OnceLock, PoisonError, RwLock};

use futures::future::BoxFuture;
use krishiv_common::config::{ConfigValue, SESSION_TIME_ZONE};
use krishiv_common::error::{
    KrishivError, KrishivInvalidFormatOptionValue, StreamingOutputModeUnsupportedDatasource,
};
use krishiv_common::secret::{OptionValue, SecretString, SecretValue};
use krishiv_connectors_jdbc::stream::mark::Lineage;
use krishiv_connectors_jdbc::stream::options::{Delivery as Asked, SinkOptions};
use krishiv_connectors_jdbc::stream::retry::Open;
use krishiv_connectors_jdbc::stream::server::Server;
use krishiv_connectors_jdbc::stream::sink::{PostgresSink, Start};
use krishiv_connectors_jdbc::url;
use krishiv_connectors_jdbc::write::columns::{Field, Names};
use krishiv_exec::mv_table::SinkWriter;
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
use krishiv_memory::ConsumerHandle;
use krishiv_optimizer::ivm::unique_keys;
use krishiv_plan::analyzer::{OutputMode, Privilege, Securable, SecurableUse};
use krishiv_sql::StatementClass;
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::delivery::SINK_DELIVERY_OPTION;
use krishiv_stream::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter,
};
use krishiv_types::stream::{QueryId, SinkId};

use crate::Session;
use crate::dataframe::Analysis;
use crate::jdbc_write::{column_type, unsupported};
use crate::session::internal;
use crate::stream::Target;

/// The format's name.
pub(crate) const POSTGRESQL: &str = "postgresql";

/// Checks the query and its options and asks for the rights on the server's database. Gives the target to start the
/// query with, and the rights to ask for again while it runs. Nothing is dialled.
///
/// # Errors
/// A refused option, output mode, address or right.
pub(crate) async fn prepare(
    session: &Session,
    analysis: &Analysis,
    mode: OutputMode,
    options: &BTreeMap<String, OptionValue>,
    checkpoint: Option<&CheckpointRoot>,
) -> Result<(Target, [SecurableUse; 2]), KrishivError> {
    if mode == OutputMode::Complete {
        return Err(StreamingOutputModeUnsupportedDatasource {
            class_name: POSTGRESQL.to_owned(),
            output_mode: mode.name().to_owned(),
        }
        .into());
    }
    let checkpoint = checkpoint
        .ok_or_else(|| internal("a postgresql stream has no checkpoint folder".to_owned()))?;
    let options = parse(options)?;
    let update = mode == OutputMode::Update;
    if update && options.key.is_empty() {
        return Err(invalid(
            "upsertKey",
            "update mode needs it; without a key only append mode is written",
        ));
    }
    if options.delivery != Asked::ExactlyOnce {
        return Err(invalid("delivery", "it can only be `exactly_once`"));
    }
    let properties: url::Properties = [("user", &options.user), ("password", &options.password)]
        .into_iter()
        .filter_map(|(name, value)| Some((name.to_owned(), value.clone()?)))
        .collect();
    let address = session.postgres_address(&options.url, &properties, invalid)?;
    let zone_name = analysis
        .env
        .config
        .get(&SESSION_TIME_ZONE)
        .and_then(ConfigValue::as_str)
        .unwrap_or("UTC")
        .trim()
        .to_owned();
    let zone = resolve_zone(&zone_name)?;
    // Both rights: whether the mark table must be created is known only once the server was asked.
    let securable = Securable::Path(OptionValue::from_user("path", &address.place));
    let privileges = [Privilege::Modify, Privilege::Create];
    session
        .authorize_securable(&securable, &privileges, StatementClass::Write)
        .await?;
    let fields = analysis
        .analyzed
        .output
        .iter()
        .map(|column| Field {
            name: column.name.clone(),
            column_type: column_type(&krishiv_plan::without_generated_marker(&column.data_type)),
            nullable: column.nullable,
        })
        .collect();
    let sink = PostgresStream {
        plan: Plan {
            options,
            fields,
            unique: unique_keys(analysis.analyzed.plan.root()),
            update,
            names: Names {
                case_sensitive: analysis.env.analysis.conf.case_sensitive,
            },
            zone,
            zone_name,
            checkpoint: checkpoint.clone(),
            place: address.place,
            open: Arc::new(Server {
                target: Arc::new(address.target),
                allowed: address.allowed,
                memory: ConsumerHandle::register(
                    Arc::clone(&session.state.memory),
                    "postgresql stream sink",
                    None,
                ),
            }),
        },
        fence: OnceLock::new(),
        started: RwLock::new(None),
    };
    let uses = privileges.map(|privilege| SecurableUse {
        securable: securable.clone(),
        privilege,
        columns: BTreeSet::new(),
        whole: false,
    });
    Ok((Target::CheckedPostgres(Arc::new(sink)), uses))
}

/// Reads the options. `krishiv.delivery` is the query's own, not the sink's.
fn parse(options: &BTreeMap<String, OptionValue>) -> Result<SinkOptions, KrishivError> {
    let mut revealed = Vec::with_capacity(options.len());
    for (name, value) in options {
        if name.eq_ignore_ascii_case(SINK_DELIVERY_OPTION) {
            continue;
        }
        let value = match value {
            OptionValue::Plain(text) => SecretString::new(text.clone()),
            OptionValue::Url(address) => address.expose_secret(),
            OptionValue::Secret(SecretValue::Inline(secret)) => secret.clone(),
            OptionValue::Secret(SecretValue::Reference { .. }) => {
                return Err(unsupported(&format!(
                    "a secret reference in the option {name} of the postgresql sink"
                )));
            }
        };
        revealed.push((name.as_str(), value));
    }
    SinkOptions::parse(
        revealed
            .iter()
            .map(|(name, value)| (*name, value.expose_secret())),
    )
    .map_err(|e| invalid("options", &e.to_string()))
}

/// A refused option. The value is left out: a URL or an option may hold a password.
fn invalid(option: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: "(not shown)".to_owned(),
        option: format!("\"{option}\""),
        format: format!("\"{POSTGRESQL}\""),
        reason: reason.to_owned(),
    }
    .into()
}

/// What is known of the sink before the query has its id.
struct Plan {
    options: SinkOptions,
    fields: Vec<Field>,
    unique: Vec<Vec<usize>>,
    update: bool,
    names: Names,
    zone: ZoneRef,
    zone_name: String,
    checkpoint: CheckpointRoot,
    place: String,
    open: Arc<dyn Open>,
}

/// What the mark row refuses an older deployment of the query by.
#[derive(Debug, Default)]
struct Fence {
    /// `krishiv.stream.writerToken`.
    token: Option<i64>,
    /// `krishiv.stream.writerScope`.
    scope: Option<String>,
}

/// The sink of one query. Its `recover` checks the server and makes the sink that writes.
pub(crate) struct PostgresStream {
    plan: Plan,
    /// Set when the query's run is known, before it recovers.
    fence: OnceLock<Fence>,
    /// Replaced when the query recovers again.
    started: RwLock<Option<Arc<PostgresSink>>>,
}

impl fmt::Debug for PostgresStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresStream")
            .field("options", &self.plan.options)
            .finish_non_exhaustive()
    }
}

impl PostgresStream {
    /// Takes the writer token and scope of the run the sink is made for.
    pub(crate) fn fence(
        &self,
        token: Option<u64>,
        scope: Option<String>,
    ) -> Result<(), KrishivError> {
        let token = token
            .map(i64::try_from)
            .transpose()
            .map_err(|_| internal("the writer token is above 2^63 - 1".to_owned()))?;
        self.fence
            .set(Fence { token, scope })
            .map_err(|_| internal("the postgresql sink was made for two runs".to_owned()))
    }

    fn started(&self) -> Result<Arc<PostgresSink>, KrishivError> {
        self.started
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| internal("the postgresql sink was used before its recovery".to_owned()))
    }

    async fn start(
        &self,
        query: QueryId,
        id: &SinkId,
        cleanup: &StagedCleanup<'_>,
    ) -> Result<Arc<PostgresSink>, KrishivError> {
        let plan = &self.plan;
        let fence = self.fence.get().ok_or_else(|| {
            internal("the postgresql sink does not know the run it is for".to_owned())
        })?;
        let run = Runs::new(cleanup.writer, cleanup.generation, cleanup.writers);
        let sink = PostgresSink::start(Start {
            id: id.clone(),
            query,
            scope: fence.scope.clone(),
            options: plan.options.clone(),
            fields: plan.fields.clone(),
            unique: plan.unique.clone(),
            update: plan.update,
            names: plan.names,
            zone: plan.zone.clone(),
            zone_name: plan.zone_name.clone(),
            writer: writer_text(cleanup.writer, cleanup.generation)?,
            token: fence.token,
            lineage: Arc::new(run),
            store: Arc::clone(plan.checkpoint.store()),
            root: plan.checkpoint.root().clone(),
            place: plan.place.clone(),
            open: Arc::clone(&plan.open),
        })
        .await?;
        let sink = Arc::new(sink);
        *self.started.write().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&sink));
        Ok(sink)
    }
}

impl StreamSink for PostgresStream {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    /// The start claims the mark row, and a commit of any other writer is refused there.
    fn enforces_writer_token(&self) -> bool {
        true
    }

    /// As the sink answers, which has not started when this is asked.
    fn stages_as(&self, txn: &PreparedTxn) -> bool {
        !txn.payload.is_json()
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>, KrishivError> {
        self.started()?.writer(ctx)
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome, KrishivError>> {
        Box::pin(async move { self.started()?.commit(key, txns).await })
    }

    fn recover<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged, KrishivError>> {
        Box::pin(async move {
            let sink = self.start(query_id, sink_id, &cleanup).await?;
            sink.recover(query_id, sink_id, cleanup).await
        })
    }

    fn abort<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move { self.started()?.abort(query_id, sink_id, txns).await })
    }
}

/// A run of a query as the mark row names it. Every start has a writer id of its own, so it stands for the cluster
/// and the incarnation is always 0.
fn writer_text(writer: WriterId, generation: u32) -> Result<String, KrishivError> {
    Ok(SinkWriter::new(Some(&writer.hex()), 0, generation)?.to_text())
}

/// The runs that started in this checkpoint folder, which are those this run may follow. A run that another one
/// replaced does not know the newer one, and neither does the owner of a copied folder know the original's later
/// runs: both are refused.
struct Runs(BTreeMap<String, u32>);

impl Runs {
    fn new(own: WriterId, generation: u32, others: &BTreeSet<WriterId>) -> Self {
        // An earlier run's generation is below this one's; which it had is not recorded with its id.
        let earlier = generation.saturating_sub(1);
        let mut runs: BTreeMap<_, _> = others.iter().map(|id| (id.hex(), earlier)).collect();
        runs.insert(own.hex(), generation);
        Self(runs)
    }
}

impl Lineage for Runs {
    fn follows(&self, stored: &str) -> bool {
        let Some(run) = SinkWriter::from_text(stored).map(|run| run.to_string()) else {
            return false;
        };
        let mut parts = run.split('/');
        let (Some(id), Some("0"), Some(generation)) = (parts.next(), parts.next(), parts.next())
        else {
            return false;
        };
        let newest = self.0.get(id);
        newest.is_some_and(|newest| generation.parse::<u32>().is_ok_and(|g| g <= *newest))
    }
}

#[cfg(test)]
#[path = "jdbc_stream_tests.rs"]
mod tests;
