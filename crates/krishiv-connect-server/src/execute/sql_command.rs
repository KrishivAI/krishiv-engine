// SPDX-License-Identifier: Apache-2.0
//! `spark.sql()`: the `SqlCommand` of `Plan.command` (design P3-connect-mapping, command 5).
//!
//! The statement runs through [`Session::sql_command`]: a command (`SET`, `CREATE VIEW`, `SHOW`,
//! `INSERT`, ...) runs at once and answers a `LocalRelation` of its result rows; a query is only
//! analyzed (its errors surface here) and answers the `SQL` relation the client sends again as a
//! root relation. The stream is one `sql_command_result`, then, for a command only, one
//! `metrics` response (empty until command metrics exist; Spark sends it when `isCommand` and
//! skips it for a query), then `result_complete` for a reattachable operation: no schema or
//! batch response (Spark's `handleSqlCommand`).
//!
//! The statement is `SqlCommand.input` when set (what PySpark 4.x sends for every `spark.sql()`),
//! else the deprecated `sql` field. A command's result is one IPC stream; it is capped at
//! `0.7 x maxBatchSize` as Spark's single batch is (Spark asserts; Krishiv refuses with a typed
//! error). Unlike Spark's single batch it may hold several record batches.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature, OperationCanceled};
use krishiv_connect::Deep;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::execute_plan_response::{
    Metrics, ResponseType, ResultComplete, SqlCommandResult,
};
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::plan::compressed_operation::OpType as CompressedOpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect::translate::{
    TranslateConf, sql_command_relation, sql_has_parameters, translate_relation,
};
use krishiv_plan::PlanNode;
use krishiv_session::{QueryOptions, Session, SqlOutcome};

use super::compressed::{decode_command, decompress};
use super::{Caller, Executed, Sender, Stop, arrow, deep, execution_plan};
use crate::manager::SessionEntry;
use crate::operation::ExecuteLimits;

/// The command of `plan`, when it is a `SqlCommand` (a compressed command is decompressed
/// first, off the async workers, bounded by `maxPlanSize`). It is copied and dropped on a
/// big-stack thread: its relation may nest to `max_nesting`.
pub(super) async fn of(
    plan: &pb::Plan,
    limits: &ExecuteLimits,
) -> Result<Option<Deep<pb::Command>>, KrishivError> {
    let copied = |sql: &pb::SqlCommand| {
        deep(|| {
            Deep::new(pb::Command {
                command_type: Some(pb::command::CommandType::SqlCommand(Box::new(sql.clone()))),
            })
        })
    };
    let command = match &plan.op_type {
        Some(OpType::Command(command)) => match &command.command_type {
            Some(pb::command::CommandType::SqlCommand(sql)) => Some(copied(sql)?),
            _ => None,
        },
        Some(OpType::CompressedOperation(c))
            if CompressedOpType::try_from(c.op_type) == Ok(CompressedOpType::Command) =>
        {
            let c = (**c).clone();
            let max = limits.max_plan_size;
            let bytes = tokio::task::spawn_blocking(move || decompress(&c, max))
                .await
                .map_err(|e| -> KrishivError {
                    krishiv_common::error::InternalError {
                        message: format!("decompressing a plan: {e}"),
                    }
                    .into()
                })??;
            match &decode_command(&bytes)?.op_type {
                Some(OpType::Command(command)) => match &command.command_type {
                    Some(pb::command::CommandType::SqlCommand(sql)) => Some(copied(sql)?),
                    _ => None,
                },
                _ => None,
            }
        }
        _ => None,
    };
    Ok(command)
}

/// What a `sql_command` answers.
pub(super) struct Answer {
    /// The relation of the `sql_command_result`.
    pub(super) relation: pb::Relation,
    /// Whether the statement was a command that ran (a `metrics` response follows).
    pub(super) is_command: bool,
}

/// The statement of a plan whose root relation is `spark.sql` text, as a `SqlCommand`: Spark
/// analyzes a root `Sql` relation through `session.sql`, so a command in it (`SHOW TABLES`,
/// `CREATE ..`) runs once, when the plan executes (Spark 4.2.0: `ExecutePlan` of a root `sql`).
pub(super) fn of_root(plan: &pb::Plan) -> Option<pb::SqlCommand> {
    match &plan.op_type {
        Some(OpType::Root(relation)) if matches!(relation.rel_type, Some(RelType::Sql(_))) => {
            Some(pb::SqlCommand {
                input: Some((**relation).clone()),
                ..Default::default()
            })
        }
        _ => None,
    }
}

/// The statement of a command [`of`] returned.
///
/// # Errors
/// `INTERNAL_ERROR` when the command is gone or is not a `SqlCommand`.
pub(super) fn statement(command: &Deep<pb::Command>) -> Result<&pb::SqlCommand, KrishivError> {
    match command.get().and_then(|c| c.command_type.as_ref()) {
        Some(pb::command::CommandType::SqlCommand(sql)) => Ok(sql),
        _ => Err(internal("a sql_command lost its variant")),
    }
}

/// The root plan over the relation of a `sql_command` with DataFrame arguments
/// (`WithRelations`), when it is one.
pub(super) fn referencing(
    command: &pb::SqlCommand,
) -> Result<Option<Deep<pb::Plan>>, KrishivError> {
    command
        .input
        .as_ref()
        .filter(|r| matches!(r.rel_type, Some(RelType::WithRelations(_))))
        .map(|r| {
            deep(|| {
                Deep::new(pb::Plan {
                    op_type: Some(OpType::Root(Box::new(r.clone()))),
                })
            })
        })
        .transpose()
}

/// Runs `command` on `session` under operation `id`: the relation to answer. The session time
/// zone of a command's result is read after the command ran (it may have been `SET`).
///
/// # Errors
/// The parameter binding errors (`UNBOUND_SQL_PARAMETER`, `INVALID_SQL_ARG`);
/// `KRISHIV_UNSUPPORTED_FEATURE` for a result over the batch cap;
/// `CONNECT_INVALID_PLAN.SQL_COMMAND_EXPECTS_SQL_OR_WITH_RELATIONS` for another `input`; the
/// statement's parse, analysis and run errors.
pub(super) async fn run(
    session: &Session,
    command: &pb::SqlCommand,
    options: QueryOptions,
    max_batch_size: usize,
) -> Result<Answer, KrishivError> {
    let relation = sql_command_relation(command)?;
    let Some(RelType::Sql(sql)) = &relation.rel_type else {
        return Err(internal(
            "a SQL command did not translate to a SQL relation",
        ));
    };
    let outcome = if sql_has_parameters(sql) {
        // The values are written into the text that runs now. The relation answered keeps its
        // arguments, as Spark's does, so each later analysis binds them under its own settings.
        // The text is translated as written: `sql_command_bound` substitutes it, once. An
        // expression-string argument is substituted here, as Spark's `parseExpression` does.
        let base = super::translate_conf(session);
        let conf = TranslateConf {
            variables: base.variables.clone().keeping_sql_text(),
            ..base
        };
        let plan = translate_relation(&relation, &conf)?;
        let PlanNode::Sql { query, args } = &plan.root().node else {
            return Err(internal("a SQL relation did not translate to SQL text"));
        };
        session.sql_command_bound(query, args, options).await?
    } else {
        session.sql_command_with(&sql.query, options).await?
    };
    match outcome {
        SqlOutcome::Query(_) => Ok(Answer {
            relation,
            is_command: false,
        }),
        SqlOutcome::Command(df) => {
            let tz: Option<Arc<str>> = session
                .conf()
                .get("spark.sql.session.timeZone")
                .map(Arc::from);
            let tz = tz.as_ref();
            let schema = df.schema_boxed().await?;
            let mut batches = Vec::new();
            for batch in df.collect_boxed().await? {
                batches.push(arrow::spark_batch(&batch, tz)?);
            }
            if batches.is_empty() {
                batches.push(arrow::empty_batch(&schema, tz)?);
            }
            let data = arrow::ipc_stream_of(&batches, None)?;
            drop(batches);
            #[expect(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "Spark's (maxBatchSize * 0.7).toLong on a positive size"
            )]
            let cap = (max_batch_size as f64 * 0.7) as usize;
            if data.len() > cap {
                return Err(KrishivUnsupportedFeature {
                    feature: format!(
                        "a SQL command result of {} bytes, over the {cap}-byte batch cap \
                         (0.7 x spark.connect.grpc.arrow.maxBatchSize)",
                        data.len()
                    ),
                }
                .into());
            }
            Ok(Answer {
                relation: pb::Relation {
                    common: None,
                    rel_type: Some(RelType::LocalRelation(pb::LocalRelation {
                        data: Some(data),
                        schema: None,
                    })),
                },
                is_command: true,
            })
        }
        _ => Err(internal("an unknown outcome of a SQL command")),
    }
}

/// The text of the `SQL` relation `relation`, its parameter values written into it.
fn text_of(session: &Session, relation: &pb::Relation) -> Result<String, KrishivError> {
    let Some(RelType::Sql(sql)) = &relation.rel_type else {
        return Err(internal(
            "a SQL command did not translate to a SQL relation",
        ));
    };
    if !sql_has_parameters(sql) {
        return Ok(sql.query.clone());
    }
    // The values are written into the text that runs now. The relation answered keeps its
    // arguments, as Spark's does, so each later analysis binds them under its own settings.
    let base = super::translate_conf(session);
    let conf = TranslateConf {
        variables: base.variables.clone().keeping_sql_text(),
        ..base
    };
    let plan = translate_relation(relation, &conf)?;
    let PlanNode::Sql { query: text, args } = &plan.root().node else {
        return Err(internal("a SQL relation did not translate to SQL text"));
    };
    session.bind_sql_args(text, args)
}

/// Temporary views made for one statement, dropped when it ends (also when it is cancelled).
struct Views<'a> {
    session: &'a Session,
    names: Vec<String>,
}

impl Drop for Views<'_> {
    fn drop(&mut self) {
        for name in &self.names {
            // `false` when the statement itself dropped the view.
            let _ = self.session.drop_temp_view(name);
        }
    }
}

/// Drops the views a query's `WithRelations` aliases name. Spark 4.2.0 (`transformWithRelations`)
/// registers each reference as a temporary view under its alias for the analysis and drops it
/// after (in a `finally`: also when the analysis fails), so a client view of that name is replaced and then gone (probed on Spark 4.2.0:
/// `v` read `0..4` before, `TABLE_OR_VIEW_NOT_FOUND` after). Krishiv reads the references as
/// `WITH` definitions and never touches the views, so the drop is made here.
/// The drop holds the aliases as a command does ([`with_references`]), so it waits for a command
/// whose argument views have these names.
pub(super) async fn drop_reference_views(entry: &SessionEntry, command: &pb::SqlCommand) {
    let Some(RelType::WithRelations(w)) = command.input.as_ref().and_then(|r| r.rel_type.as_ref())
    else {
        return;
    };
    let names: Vec<&str> = w
        .references
        .iter()
        .filter_map(|reference| match &reference.rel_type {
            Some(RelType::SubqueryAlias(a)) => Some(a.alias.as_str()),
            _ => None,
        })
        .collect();
    let _serial = entry.argument_views(&names).await;
    for name in names {
        // `false` when no view had the name.
        let _ = entry.session().drop_temp_view(name);
    }
}

/// Runs a command with DataFrame arguments (`spark.sql("INSERT INTO t SELECT * FROM {d}", d=df)`),
/// or `None` when the statement is a query (or not a shape this handles), which the caller
/// analyzes and answers as it is. As Spark 4.2.0 does: each argument is a temporary view under
/// the client's alias while the command runs, and is dropped afterwards, so a view the command
/// defines over one cannot be read later. As Spark's `createOrReplaceTempView`, an argument replaces
/// a view of the client's with the same name (and a later argument an earlier one of its alias),
/// and that name is gone afterwards.
///
/// # Errors
/// The argument relations' errors, and as [`run`].
pub(super) async fn with_references(
    entry: &Arc<SessionEntry>,
    command: &pb::SqlCommand,
    limits: &ExecuteLimits,
    query_options: &QueryOptions,
    helper_options: &QueryOptions,
    caller: &Caller,
) -> Result<Option<Answer>, KrishivError> {
    let Some(RelType::WithRelations(w)) = command.input.as_ref().and_then(|r| r.rel_type.as_ref())
    else {
        return Ok(None);
    };
    let Some(root) = w.root.as_deref() else {
        return Ok(None);
    };
    let mut aliases = Vec::with_capacity(w.references.len());
    for reference in &w.references {
        match &reference.rel_type {
            Some(RelType::SubqueryAlias(a)) => match a.input.as_deref() {
                Some(input) => aliases.push((a.alias.as_str(), input)),
                None => return Ok(None),
            },
            _ => return Ok(None),
        }
    }
    if aliases.is_empty() || !matches!(root.rel_type, Some(RelType::Sql(_))) {
        return Ok(None);
    }
    let session = entry.session();
    let statement = deep(|| {
        Deep::new(pb::SqlCommand {
            input: Some(root.clone()),
            ..Default::default()
        })
    })?;
    let statement = statement
        .get()
        .ok_or_else(|| internal("a SQL command lost its statement"))?;
    let text = text_of(session, &sql_command_relation(statement)?)?;
    if !session.is_command_text(&text).await {
        return Ok(None);
    }
    // The aliases are held until the views are dropped (declared before `views`, so released after
    // them), also when the statement is cancelled. A statement naming an alias in use waits.
    let names: Vec<&str> = aliases.iter().map(|(a, _)| *a).collect();
    let _serial = entry.argument_views(&names).await;
    // The frames hold what their relations read (local relations) while the views are used.
    let mut held = Vec::with_capacity(aliases.len());
    let mut views = Views {
        session,
        names: Vec::with_capacity(aliases.len()),
    };
    for (alias, input) in aliases {
        let plan = deep(|| {
            Deep::new(pb::Plan {
                op_type: Some(OpType::Root(Box::new(input.clone()))),
            })
        })?;
        let plan = plan
            .get()
            .ok_or_else(|| internal("a SQL argument lost its relation"))?;
        let Executed::Relation(requested) = Box::pin(execution_plan(
            entry,
            plan,
            limits,
            helper_options,
            helper_options,
            caller,
        ))
        .await?
        else {
            return Err(internal("a SQL argument is not a relation"));
        };
        // The operation id belongs to the statement, which takes it once.
        let df = requested.frame(session, helper_options.clone()).await?;
        df.create_or_replace_temp_view(&format!("`{}`", alias.replace('`', "``")))
            .await?;
        views.names.push(alias.to_owned());
        held.push((requested, df));
    }
    let answer = run(
        session,
        statement,
        query_options.clone(),
        limits.max_batch_size,
    )
    .await?;
    drop(views);
    drop(held);
    Ok(Some(answer))
}

fn internal(message: &str) -> KrishivError {
    krishiv_common::error::InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// Streams the answer of a `sql_command` and ends the operation (`Work::Command`).
pub(super) async fn produce(sender: &Sender, answer: Answer) -> Result<(), Stop> {
    sender.admit().await?;
    sender
        .send(
            sender.response(Some(ResponseType::SqlCommandResult(SqlCommandResult {
                relation: Some(answer.relation),
            }))),
        )
        .await?;
    if answer.is_command {
        // The operator tree needs a session hook for a command's metrics: empty until then.
        let mut metrics = sender.response(None);
        metrics.metrics = Some(Metrics::default());
        sender.send(metrics).await?;
    }
    // As `produce` of the batches ends: atomic with interrupts.
    if !sender.op.finish() {
        return Err(Stop::Failed(OperationCanceled {}.into()));
    }
    if sender.op.reattachable() {
        sender
            .send(sender.response(Some(ResponseType::ResultComplete(ResultComplete {}))))
            .await?;
    }
    sender.op.replay().finish(None);
    Ok(())
}

#[cfg(test)]
mod reference_view_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use krishiv_common::principal::{Principal, PrincipalKind};
    use krishiv_session::Session;
    use krishiv_session::auth::{Authenticated, Method, Role};

    use super::{RelType, drop_reference_views, pb};
    use crate::manager::{SessionLimits, SessionManager};

    #[tokio::test]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn a_query_does_not_drop_the_view_of_a_command_in_flight() {
        let manager =
            SessionManager::from_base(Session::new().expect("session"), SessionLimits::default());
        let caller = Authenticated::new(
            Principal::new("alice", PrincipalKind::User),
            Some(Role::Operator),
            Method::Token,
        );
        let entry = manager
            .get_or_create(&caller, "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10", None, "u")
            .expect("create");
        let held = entry.argument_views(&["frame_0"]).await;
        let df = entry.session().sql("SELECT 1 AS id").await.expect("frame");
        df.create_or_replace_temp_view("frame_0")
            .await
            .expect("view");
        let relation = |rel_type| pb::Relation {
            common: None,
            rel_type: Some(rel_type),
        };
        let command = pb::SqlCommand {
            input: Some(relation(RelType::WithRelations(Box::new(
                pb::WithRelations {
                    root: None,
                    references: vec![relation(RelType::SubqueryAlias(Box::new(
                        pb::SubqueryAlias {
                            alias: "frame_0".to_owned(),
                            ..Default::default()
                        },
                    )))],
                },
            )))),
            ..Default::default()
        };
        let query = tokio::spawn({
            let entry = Arc::clone(&entry);
            async move { drop_reference_views(&entry, &command).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!query.is_finished(), "the drop waits for the alias");
        // `drop_temp_view` answers whether the view was there; put it back for the query's drop.
        assert!(entry.session().drop_temp_view("frame_0"));
        df.create_or_replace_temp_view("frame_0")
            .await
            .expect("view");
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), query)
            .await
            .expect("freed")
            .expect("joined");
        assert!(!entry.session().drop_temp_view("frame_0"));
    }
}
