// SPDX-License-Identifier: Apache-2.0
//! What an app session ([`Session::is_app`], DP-E2) may ask of Spark Connect: which commands and
//! which `Catalog` calls are refused before their class is checked.
//!
//! Both lists are exhaustive, so a new command or call has to be placed. A statement
//! (`sql_command`, a `SQL` relation) is decided by the session's own statement list, and a write by
//! the session's writers, which know the save mode and the target.
//!
//! The RPCs need no list: `Config` sets keys through the session's `conf`, which refuses the
//! managed ones, and the others act on the caller's own session and operations, whose key
//! includes the app ([`super::SessionOwner`]). A clone keeps the principal, and with it these rules.

use krishiv_common::error::{KrishivError, KrishivSessionModeNotAllowed};
use krishiv_connect::extension::TYPE_URL_PREFIX;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::command::CommandType;
use krishiv_connect::proto::v4_3::ml_command::Command as MlCommandType;
use krishiv_connect::translate::CatalogCall;
use krishiv_session::{Session, StatementClass};

use super::{Authenticated, Check, check_command, enforce};

/// Why an app session is refused a request: the class its audit record names, and what it asked.
type Refusal = (StatementClass, &'static str);

/// What a command is checked as: its class, and whether an app session is refused it.
#[derive(Debug, Clone)]
pub(crate) struct CommandCheck {
    check: Check,
    app: Option<Refusal>,
}

impl CommandCheck {
    /// The checks of `command`.
    pub(crate) fn of(command: &pb::Command) -> Self {
        Self {
            check: check_command(command),
            app: refused_command(command),
        }
    }

    /// Applies them to `session`: the app refusal first, then the class ([`enforce`]).
    ///
    /// # Errors
    /// `KRISHIV_SESSION_MODE_NOT_ALLOWED` for an app session, else [`enforce`]'s.
    pub(crate) async fn enforce(&self, session: &Session) -> Result<(), KrishivError> {
        if let Some((class, what)) = self.app {
            session.refuse_app(class, what)?;
        }
        enforce(&self.check, session).await
    }
}

/// Refuses an app session a `Catalog` call that changes a catalog object or the shared cache.
///
/// # Errors
/// `KRISHIV_SESSION_MODE_NOT_ALLOWED`.
pub(crate) fn allows_catalog_call(
    call: &CatalogCall,
    session: &Session,
) -> Result<(), KrishivError> {
    match refused_catalog_call(call) {
        Some((class, what)) => session.refuse_app(class, what),
        None => Ok(()),
    }
}

/// Refuses a session built for `caller` that lost the app acting for them: a session factory of an
/// embedder that builds its own principal would else give the app the person's full rights.
///
/// # Errors
/// `KRISHIV_SESSION_MODE_NOT_ALLOWED`.
pub(crate) fn ensure_kept(caller: &Authenticated, session: &Session) -> Result<(), KrishivError> {
    if caller.principal.acting_app.is_none() || session.is_app() {
        return Ok(());
    }
    tracing::error!(
        target: "krishiv::connect",
        principal = %caller.principal.name,
        "the session factory dropped the app that acts for the caller; refused"
    );
    Err(KrishivSessionModeNotAllowed {
        mode: "app".to_owned(),
        what: "a session that does not name its app".to_owned(),
    }
    .into())
}

fn refused_command(command: &pb::Command) -> Option<Refusal> {
    // Refused by the translation for every session.
    let command = command.command_type.as_ref()?;
    match command {
        CommandType::MergeIntoTableCommand(merge) => merge.with_schema_evolution.then_some((
            StatementClass::Write,
            "a write that changes the table's schema",
        )),
        CommandType::CreateDataframeView(view) => view
            .is_global
            .then_some((StatementClass::Ddl, "a global temporary view")),
        // A local checkpoint is the session's own cache; a reliable one writes to a directory.
        CommandType::CheckpointCommand(checkpoint) => {
            (!checkpoint.local).then_some((StatementClass::Write, "a checkpoint to a directory"))
        }
        // SQL and writes are decided by statement, and by the session's writers. The others are
        // functions and sources of this session only; `Usage` on `System("udf")` still decides.
        CommandType::SqlCommand(_)
        | CommandType::WriteOperation(_)
        | CommandType::WriteOperationV2(_)
        | CommandType::RegisterFunction(_)
        | CommandType::RegisterTableFunction(_)
        | CommandType::RegisterDataSource(_)
        | CommandType::GetResourcesCommand(_)
        | CommandType::RemoveCachedRemoteRelationCommand(_) => None,
        CommandType::MlCommand(ml) => match &ml.command {
            Some(MlCommandType::CleanCache(_)) => None,
            _ => Some((StatementClass::Session, "ml_command")),
        },
        CommandType::CreateResourceProfileCommand(_) => {
            Some((StatementClass::Admin, "create_resource_profile_command"))
        }
        CommandType::ExecuteExternalCommand(_) => {
            Some((StatementClass::Write, "execute_external_command"))
        }
        CommandType::PipelineCommand(_) => Some((StatementClass::Ddl, "pipeline_command")),
        CommandType::WriteStreamOperationStart(_)
        | CommandType::StreamingQueryCommand(_)
        | CommandType::StreamingQueryManagerCommand(_)
        | CommandType::StreamingQueryListenerBusCommand(_) => {
            Some((StatementClass::Write, "streaming commands"))
        }
        // Storing and dropping alike: a stored function is run by other sessions.
        CommandType::Extension(any)
            if any.type_url.strip_prefix(TYPE_URL_PREFIX) == Some("PersistPythonFunction") =>
        {
            Some((StatementClass::Ddl, "a change of a stored function"))
        }
        CommandType::Extension(_) => Some((StatementClass::Session, "extension")),
    }
}

fn refused_catalog_call(call: &CatalogCall) -> Option<Refusal> {
    const DDL: StatementClass = StatementClass::Ddl;
    match call {
        CatalogCall::CurrentDatabase
        | CatalogCall::SetCurrentDatabase(_)
        | CatalogCall::ListDatabases(_)
        | CatalogCall::ListTables(..)
        | CatalogCall::ListFunctions(..)
        | CatalogCall::ListColumns { .. }
        | CatalogCall::GetDatabase(_)
        | CatalogCall::GetTable { .. }
        | CatalogCall::GetFunction { .. }
        | CatalogCall::DatabaseExists(_)
        | CatalogCall::TableExists { .. }
        | CatalogCall::FunctionExists { .. }
        | CatalogCall::CurrentCatalog
        | CatalogCall::SetCurrentCatalog(_)
        | CatalogCall::ListCatalogs(_)
        | CatalogCall::ListPartitions(_)
        | CatalogCall::ListViews(..)
        | CatalogCall::GetTableProperties(_)
        | CatalogCall::GetCreateTableString { .. }
        | CatalogCall::IsCached(_)
        // The session's own view, and the cache entries `CACHE TABLE` may make too.
        | CatalogCall::DropTempView(_)
        | CatalogCall::CacheTable { .. }
        | CatalogCall::UncacheTable(_) => None,
        CatalogCall::CreateTable(_) => Some((DDL, "CREATE TABLE")),
        CatalogCall::DropTable { .. } => Some((DDL, "DROP TABLE")),
        CatalogCall::DropView { .. } => Some((DDL, "DROP VIEW of a stored view")),
        CatalogCall::DropGlobalTempView(_) => Some((DDL, "DROP VIEW of a global view")),
        CatalogCall::CreateDatabase { .. } => Some((DDL, "CREATE SCHEMA")),
        CatalogCall::DropDatabase { .. } => Some((DDL, "DROP SCHEMA")),
        CatalogCall::RecoverPartitions(_) => Some((DDL, "REPAIR TABLE")),
        CatalogCall::TruncateTable(_) => Some((StatementClass::Write, "TRUNCATE TABLE")),
        CatalogCall::AnalyzeTable { .. } => Some((DDL, "ANALYZE TABLE")),
        CatalogCall::ClearCache => Some((StatementClass::Admin, "CLEAR CACHE")),
        CatalogCall::RefreshTable(_) | CatalogCall::RefreshByPath(_) => {
            Some((StatementClass::Session, "REFRESH"))
        }
    }
}

#[cfg(test)]
#[path = "app_tests.rs"]
mod tests;
