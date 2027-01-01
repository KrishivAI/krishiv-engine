// SPDX-License-Identifier: Apache-2.0
//! Declared `postgres` catalogs (feature `postgres-session`): the tables of a PostgreSQL database, read in
//! place under `catalog.schema.table`. The declaration names the platform's address, never the database's.
//!
//! - **Credentials.** Each session with the database asks the platform for its own ([`Platform::grant`]), as the
//!   person who runs the statement, right before it connects. A plan holds the table's names and the caller, so a
//!   kept one asks again. The password is overwritten once the session is open; the end of the session is told to
//!   the platform ([`Lease`]), in the background.
//! - **Names** go to the platform as written; it answers the exact ones, which are used, quoted, from then on.
//! - **Nothing is cached**: what one person may see is never kept for another.
//! - **Errors** hold a fixed sentence and the SQLSTATE, never the server's text, address, role or database.
//! - Reads only, in a read-only transaction, under the platform's limits of time and rows.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use krishiv_common::config::{ConfigValue, SESSION_TIME_ZONE};
use krishiv_common::error::{
    KrishivCatalogFailure, KrishivCatalogLimitExceeded, KrishivError,
    KrishivInsufficientPermissions, KrishivInvalidConfigValue,
};
use krishiv_connectors_jdbc::clock::SparkLine;
use krishiv_connectors_jdbc::connect::Target;
use krishiv_connectors_jdbc::limits::Memory;
use krishiv_connectors_jdbc::options::Options;
use krishiv_connectors_jdbc::partition::Partitions;
use krishiv_connectors_jdbc::read::{Described, Guard, ReadError};
use krishiv_connectors_jdbc::table::{
    AddressRule, Connections, Granted, JdbcTable, Lease, schema_of,
};
use krishiv_connectors_jdbc::url::SslMode;
use krishiv_exec::planner::TableProvider;
use krishiv_kernels::datetime::{TimeZoneRules, ZoneRef, resolve_zone};
use krishiv_plan::analyzer::{
    BoxFuture, FileMetadata, NameForm, SparkProfile, TableColumn, TableIdent, TableKind, TableMeta,
    pin_without_time_travel,
};
use krishiv_plan::{Canonical, TableRead};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, DeclaredTable, LoadedDeclared,
    ScanInputs,
};
use krishiv_store::{PolicyConnector, Redirects};
use krishiv_types::DataType;

use super::{acts_as_user, key_of, quoted, rest_auth, rest_caller, unsupported};
use crate::iceberg_rest::foreign::{ForeignError, Grant, Outcome, new_read_id};
use crate::iceberg_rest::{RestCaller, RestClient, RestConfig, RestError, RestLimit};
use crate::location::RemoteLocationPolicy;

/// How long a session waits for a free one of the connection's.
const MAX_WAIT: Duration = Duration::from_secs(30);
/// How long to wait before asking again when the platform does not say.
const DEFAULT_WAIT: Duration = Duration::from_secs(1);
/// How long a new session waits for the platform to hear that the statement's last one ended.
const SETTLE: Duration = Duration::from_secs(2);
/// The longest a session may take to open.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// The largest message taken from a server that is not a row.
const MAX_MESSAGE: usize = 1 << 20;
/// The memory of a session that only asks for the columns.
const DESCRIBE_BYTES: usize = 4 << 20;

/// Builds `postgres` catalogs, whose platform hands out the credentials of each session.
#[derive(Debug, Default, Clone, Copy)]
pub struct PostgresFactory;

impl PostgresFactory {
    fn config(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        resolve: bool,
    ) -> Result<RestConfig, KrishivError> {
        let act_as_user = acts_as_user(decl)?;
        let uri = decl.uri.as_deref().ok_or_else(|| -> KrishivError {
            KrishivInvalidConfigValue {
                value: "''".to_owned(),
                key: format!("\"{}\"", key_of(decl, "uri")),
                reason: "this catalog type needs a uri".to_owned(),
            }
            .into()
        })?;
        let mut config = RestConfig::new(uri)?;
        config.warehouse.clone_from(&decl.warehouse);
        config.auth = rest_auth(decl, deps, resolve)?;
        config.act_as_user = act_as_user;
        // The declarations allow `http://` only on a loopback address.
        config.allow_http = decl.allow_insecure || uri.to_ascii_lowercase().starts_with("http://");
        config.limits.request_timeout = deps.request_timeout;
        config.limits.max_response_bytes =
            usize::try_from(deps.max_response_bytes).unwrap_or(usize::MAX);
        config.egress = Some(
            PolicyConnector::new(
                deps.egress.scope(decl.declared_hosts()),
                Redirects::None,
                deps.proxy.clone(),
            )
            .without_provider_literals(),
        );
        Ok(config)
    }
}

impl CatalogFactory for PostgresFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Postgres
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        Self::config(decl, deps, false)?.validate()
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let client = RestClient::new(
            decl.name.clone(),
            Self::config(decl, deps, true)?,
            Arc::new(RemoteLocationPolicy::default()),
        )?;
        // The database's address comes with each grant, so the rule sees the resolved address only.
        let scope = deps.egress.scope(std::iter::empty::<&str>());
        Ok(Arc::new(PostgresDeclared {
            name: decl.name.clone(),
            client: Arc::new(client),
            allowed: Arc::new(move |ip| scope.permits(None, ip)),
            max_wait: MAX_WAIT,
            epoch: AtomicU64::new(0),
        }))
    }
}

/// One declared `postgres` catalog.
struct PostgresDeclared {
    name: String,
    client: Arc<RestClient>,
    allowed: AddressRule,
    max_wait: Duration,
    /// Moved by `REFRESH TABLE`, so plans and frames that read a table are analyzed again.
    epoch: AtomicU64,
}

impl std::fmt::Debug for PostgresDeclared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresDeclared")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// The runtime the calls run on: the query's I/O runtime, else the current one.
fn runtime(inputs: Option<&ScanInputs>) -> Result<Handle, KrishivError> {
    inputs
        .and_then(|inputs| inputs.io.scheduler().runtime().cloned())
        .or_else(|| Handle::try_current().ok())
        .ok_or_else(|| unsupported("reading a postgres catalog outside a Tokio runtime".to_owned()))
}

/// What a failure is about: the catalog and the quoted name of a table or a schema.
#[derive(Clone)]
struct About {
    catalog: String,
    relation: String,
}

impl About {
    fn failure(&self, reason: impl Into<String>) -> KrishivError {
        KrishivCatalogFailure {
            catalog: quoted(&self.catalog),
            relation_name: self.relation.clone(),
            reason: reason.into(),
        }
        .into()
    }

    /// The error for `error`, for the person of `caller`.
    fn error(&self, client: &RestClient, caller: &RestCaller, error: ForeignError) -> KrishivError {
        match error {
            // Only a scan gets here: at the load a missing table is `None`.
            ForeignError::NotFound => {
                self.failure("the table was dropped or hidden meanwhile; run the statement again")
            }
            ForeignError::Denied => KrishivInsufficientPermissions {
                principal: quoted(caller.act_as_user.as_deref().unwrap_or_default()),
                privilege: "SELECT".to_owned(),
                securable: format!("table {}", self.relation),
            }
            .into(),
            ForeignError::Ambiguous(names) => self.failure(format!(
                "the name fits more than one table, which differ only in case: {}; write the exact name",
                names.iter().map(|n| quoted(n)).collect::<Vec<_>>().join(", ")
            )),
            ForeignError::Conflict => {
                self.failure("the connection was changed or dropped meanwhile; run the statement again")
            }
            ForeignError::Busy(_) => {
                self.failure("all sessions of the connection are in use; run the statement again later")
            }
            ForeignError::Rest(error) => self.rest(client, error),
        }
    }

    fn rest(&self, client: &RestClient, error: RestError) -> KrishivError {
        let limits = client.limits();
        match error {
            // Their usual texts speak of Iceberg.
            RestError::Protocol(detail) => {
                tracing::warn!(
                    target: "krishiv::catalog",
                    catalog = self.catalog.as_str(),
                    table = self.relation.as_str(),
                    detail = detail.as_str(),
                    "a call of a postgres catalog failed"
                );
                self.failure("the platform's answer is not what the engine expects")
            }
            RestError::Limit(limit) => {
                let (what, value) = match limit {
                    RestLimit::Bytes => ("bytes in one response", limits.max_response_bytes),
                    RestLimit::Depth => ("the nesting depth of a response", limits.max_depth),
                    RestLimit::Entries => ("entries in one listing", limits.max_list_entries),
                    RestLimit::Pages => ("pages in one listing", limits.max_pages),
                };
                KrishivCatalogLimitExceeded {
                    source: format!(
                        "The answer of the catalog {} for {}",
                        quoted(&self.catalog),
                        self.relation
                    ),
                    limit: what.to_owned(),
                    value: value.to_string(),
                    config: if matches!(limit, RestLimit::Bytes) {
                        "a higher `krishiv.catalog.maxMetadataBytes`".to_owned()
                    } else {
                        "a higher limit, which is not a setting yet".to_owned()
                    },
                }
                .into()
            }
            error => error.into_error(&self.catalog, &self.relation, limits),
        }
    }

    /// The error for a session that the database failed. The server's text is left out.
    fn session(&self, error: &ReadError) -> KrishivError {
        if let ReadError::TooManyRows { estimated, limit } = error {
            return KrishivCatalogLimitExceeded {
                source: format!(
                    "The read of {}, which the database expects to return {estimated} rows,",
                    self.relation
                ),
                limit: "the rows one read of this connection may return".to_owned(),
                value: limit.to_string(),
                config: "a higher row limit on the connection, or a copy of the table".to_owned(),
            }
            .into();
        }
        let state = error.sqlstate();
        let sentence = match (error, state) {
            (ReadError::TimedOut(_), _) | (_, Some("57014")) => {
                "the database did not finish within the time limit of the connection"
            }
            (ReadError::Expired, _) => {
                "the time the platform gave to this read is over before all rows arrived"
            }
            (ReadError::NoEstimate, _) => {
                "the database gave no estimate of the rows, which the connection's row limit needs"
            }
            (_, Some("42P01")) => "the table is no longer in the database",
            (ReadError::ColumnsChanged, _) | (_, Some("42703")) => {
                "the table's columns changed; run the statement again"
            }
            _ => match error.reason() {
                "dns_failed" => "the database's host name could not be looked up",
                "tcp_refused" => "the database server could not be reached",
                "tcp_timeout" => "the database server did not answer in time",
                "egress_refused" => "the egress policy refused the address of the database",
                "tls_failed" => "a trusted TLS connection with the database could not be made",
                "tls_name_mismatch" => "the database's TLS certificate is for another host",
                "auth_failed" => "the database refused the connection's user or password",
                "auth_method_refused" => {
                    "the database does not sign the connection's user in with SCRAM-SHA-256"
                }
                "database_missing" => "the connection's database does not exist on the server",
                "permission_denied" => {
                    "the connection's user may not read this table in the database"
                }
                _ => "the read failed in the database or on the way to it",
            },
        };
        self.failure(match state {
            Some(state) => format!("{sentence} (SQLSTATE {state})"),
            None => sentence.to_owned(),
        })
    }
}

/// Whether the platform may have given a grant although `error` came back: after an answer that was
/// lost, also by a proxy, or that could not be read or was too large. After a refusal it has not.
fn may_hold_grant(error: &ForeignError) -> bool {
    matches!(
        error,
        ForeignError::Rest(
            RestError::Timeout
                | RestError::Transport(_)
                | RestError::Protocol(_)
                | RestError::Limit(_)
                | RestError::Status {
                    status: 502..=504,
                    ..
                }
        )
    )
}

/// The sessions with one table of a catalog, for one person.
#[derive(Clone)]
struct Platform {
    client: Arc<RestClient>,
    caller: RestCaller,
    schema: String,
    table: String,
    about: About,
    runtime: Handle,
    max_wait: Duration,
    /// The `TimeZone` of each session with the database: the zone its values are read in.
    zone: String,
    /// The messages on their way that say a session ended.
    ending: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Platform {
    /// Waits, for a short time, until the platform knows which sessions of this table ended: a connection that
    /// allows one session would else refuse the next.
    async fn settle(&self) {
        let ending =
            std::mem::take(&mut *self.ending.lock().unwrap_or_else(PoisonError::into_inner));
        let all = async {
            for message in ending {
                // A message that failed is not sent again; the grant ends by itself.
                drop(message.await);
            }
        };
        drop(tokio::time::timeout(SETTLE, all).await);
    }

    /// Asks once. The grant and what ends it come back together, so a caller that is gone by then ends it.
    async fn ask(&self) -> Result<(Grant, Session), ForeignError> {
        let this = self.clone();
        self.runtime
            .spawn_blocking(move || {
                let mut session = Session {
                    read_id: new_read_id()?,
                    platform: this,
                    outcome: Some(Outcome::Done),
                };
                let platform = &session.platform;
                let answer = platform.client.foreign_read(
                    &platform.caller,
                    &session.read_id,
                    &platform.schema,
                    &platform.table,
                );
                match answer {
                    Ok(grant) => Ok((grant, session)),
                    Err(error) => {
                        if !may_hold_grant(&error) {
                            session.outcome = None;
                        }
                        Err(error)
                    }
                }
            })
            .await
            .map_err(|_| RestError::Transport("the call did not finish".to_owned()))?
    }

    /// A grant with the table's exact schema and name, waiting for a free session when all are in use.
    async fn granted(&self) -> Result<((String, String), Granted), ForeignError> {
        self.settle().await;
        let start = Instant::now();
        let (grant, session) = loop {
            let after = match self.ask().await {
                Err(ForeignError::Busy(after)) => after,
                other => break other?,
            };
            let wait = after
                .unwrap_or(DEFAULT_WAIT)
                .max(Duration::from_millis(100));
            if start.elapsed().saturating_add(wait) > self.max_wait {
                return Err(ForeignError::Busy(after));
            }
            tokio::time::sleep(wait).await;
        };
        let granted = Granted {
            target: Target {
                host: grant.host,
                port: grant.port,
                database: Some(grant.database),
                user: grant.user,
                password: Some(grant.password.expose_secret().to_owned()),
                settings: vec![("TimeZone".to_owned(), self.zone.clone())],
                ssl_mode: if grant.verify_host {
                    SslMode::VerifyFull
                } else {
                    SslMode::VerifyCa
                },
                roots: Vec::new(),
                system_roots: true,
                scram_only: true,
                max_message: MAX_MESSAGE,
                timeout: CONNECT_TIMEOUT,
            },
            guard: Guard {
                read_only: true,
                statement_timeout: Some(grant.statement_timeout),
                max_estimated_rows: Some(grant.max_estimated_rows),
                until: Some(grant.until.into()),
            },
            lease: Box::new(session),
        };
        Ok(((grant.schema, grant.table), granted))
    }
}

impl Connections for Platform {
    fn grant(&self) -> BoxFuture<'_, Result<Granted, KrishivError>> {
        Box::pin(async move {
            let ((schema, table), granted) = self
                .granted()
                .await
                .map_err(|error| self.about.error(&self.client, &self.caller, error))?;
            // The names are those of an earlier answer; the statement is written with them.
            if schema != self.schema || table != self.table {
                return Err(self
                    .about
                    .failure("the table was renamed meanwhile; run the statement again"));
            }
            Ok(granted)
        })
    }
}

/// One grant in use. Dropping it tells the platform, without waiting for the answer.
struct Session {
    platform: Platform,
    read_id: String,
    /// What to tell; `None` when there is no grant.
    outcome: Option<Outcome>,
}

impl Lease for Session {
    fn failed(&mut self, error: &ReadError) -> KrishivError {
        self.outcome = Some(match error {
            // The engine's own checks: the database did nothing wrong.
            ReadError::TooManyRows { .. } | ReadError::Expired | ReadError::ColumnsChanged => {
                Outcome::Done
            }
            _ => Outcome::Failed {
                reason: error.reason(),
                sqlstate: error.sqlstate().map(str::to_owned),
            },
        });
        self.platform.about.session(error)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let Some(outcome) = self.outcome.take() else {
            return;
        };
        let (client, caller) = (
            Arc::clone(&self.platform.client),
            self.platform.caller.clone(),
        );
        let read_id = std::mem::take(&mut self.read_id);
        let message = self.platform.runtime.spawn_blocking(move || {
            if client.foreign_finish(&caller, &read_id, &outcome).is_err() {
                tracing::debug!(
                    target: "krishiv::catalog",
                    read_id,
                    "the platform was not told that a read ended; its grant ends by itself"
                );
            }
        });
        let mut ending = self
            .platform
            .ending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ending.retain(|message| !message.is_finished());
        ending.push(message);
    }
}

/// The memory a session that asks for the columns may use.
struct Small(usize);

impl Memory for Small {
    fn grow(&mut self, bytes: usize) -> bool {
        match self.0.checked_sub(bytes) {
            Some(left) => {
                self.0 = left;
                true
            }
            None => false,
        }
    }
}

/// One table as a statement loaded it: its names, its columns and who asked. No credential.
struct PostgresTable {
    platform: Platform,
    allowed: AddressRule,
    columns: Vec<Described>,
}

impl std::fmt::Debug for PostgresTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresTable")
            .field("relation", &self.platform.about.relation)
            .finish_non_exhaustive()
    }
}

impl DeclaredTable for PostgresTable {
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            let zone = inputs
                .config
                .get(&SESSION_TIME_ZONE)
                .and_then(ConfigValue::as_str)
                .unwrap_or("UTC")
                .trim()
                .to_owned();
            let rules = resolve_zone(&zone)?;
            let platform = Platform {
                runtime: runtime(Some(&inputs))?,
                zone: database_zone(&rules, &zone),
                ..self.platform.clone()
            };
            let options = Options::table(&platform.schema, &platform.table);
            let table: Arc<dyn TableProvider> = Arc::new(JdbcTable::over(
                Arc::new(platform),
                Arc::clone(&self.allowed),
                options,
                &self.columns,
                Partitions::whole(),
                Arc::new(rules),
                line(inputs.profile),
            ));
            Ok(table)
        })
    }

    fn open_for_write(
        self: Arc<Self>,
        _inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            Err(unsupported(format!(
                "writing to {}: a postgres catalog is read-only",
                self.platform.about.relation
            )))
        })
    }
}

fn line(profile: SparkProfile) -> SparkLine {
    match profile {
        SparkProfile::V3_5 => SparkLine::V3,
        _ => SparkLine::V4,
    }
}

impl PostgresDeclared {
    fn about(&self, parts: &[&str]) -> About {
        let relation = std::iter::once(self.name.as_str())
            .chain(parts.iter().copied())
            .map(quoted)
            .collect::<Vec<_>>()
            .join(".");
        About {
            catalog: self.name.clone(),
            relation,
        }
    }

    /// A listing, on a blocking thread; `None` when what it lists is missing or hidden.
    async fn list(
        &self,
        caller: &CatalogCaller,
        about: About,
        call: impl FnOnce(&RestClient, &RestCaller) -> Result<Vec<String>, ForeignError>
        + Send
        + 'static,
    ) -> Result<Option<Vec<String>>, KrishivError> {
        let (client, caller) = (Arc::clone(&self.client), rest_caller(caller));
        let failed = self.about(&[]).failure("the call did not finish");
        let work = move || match call(&client, &caller) {
            Ok(names) => Ok(Some(names)),
            Err(ForeignError::NotFound) => Ok(None),
            Err(error) => Err(about.error(&client, &caller, error)),
        };
        match Handle::try_current() {
            Ok(runtime) => runtime.spawn_blocking(work).await.map_err(|_| failed)?,
            // Outside a runtime the caller's thread is a blocking one already.
            Err(_) => work(),
        }
    }

    /// Asks the database for the table's columns, under a grant of its own.
    async fn describe(
        allowed: AddressRule,
        mut platform: Platform,
    ) -> Result<Option<PostgresTable>, KrishivError> {
        let ((schema, table), granted) = match platform.granted().await {
            Ok(granted) => granted,
            Err(ForeignError::NotFound) => return Ok(None),
            Err(error) => {
                return Err(platform
                    .about
                    .error(&platform.client, &platform.caller, error));
            }
        };
        platform.schema = schema;
        platform.table = table;
        let options = Options::table(&platform.schema, &platform.table);
        let columns = granted
            .describe(&allowed, Small(DESCRIBE_BYTES), &options)
            .await?;
        Ok(Some(PostgresTable {
            platform,
            allowed,
            columns,
        }))
    }
}

/// The `TimeZone` that makes PostgreSQL read values as the engine reads `rules`, the zone
/// `written` names. A fixed offset is spelled in POSIX form, where the sign is the opposite of
/// Spark's: PostgreSQL reads `GMT+02:00` as two hours behind UTC.
fn database_zone(rules: &ZoneRef, written: &str) -> String {
    match rules {
        ZoneRef::Fixed(fixed) => match fixed.offset_at_utc(0) {
            0 => "UTC".to_owned(),
            east => {
                let sign = if east > 0 { '-' } else { '+' };
                let abs = east.unsigned_abs();
                let (hours, minutes, seconds) = (abs / 3600, abs / 60 % 60, abs % 60);
                format!("<UTC>{sign}{hours:02}:{minutes:02}:{seconds:02}")
            }
        },
        // A short id (`PST`) goes by the region it names.
        ZoneRef::Named(region) => region.iana_name().unwrap_or(written).to_owned(),
    }
}

/// The analyzer's columns of what the server described.
fn columns(table: &PostgresTable) -> Result<Vec<TableColumn>, KrishivError> {
    let options = Options::table(&table.platform.schema, &table.platform.table);
    // Without `preferTimestampNTZ` the types are the same for every Spark version.
    schema_of(&table.columns, &options, SparkLine::V4)
        .fields()
        .iter()
        .map(|field| {
            Ok(TableColumn::new(
                field.name(),
                DataType::from_arrow_field(field)?,
                field.is_nullable(),
            ))
        })
        .collect()
}

impl CallerCatalog for PostgresDeclared {
    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    fn invalidate(&self, _caller: &CatalogCaller, _id: &TableIdent) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    fn refresh<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        let form = NameForm {
            case_sensitive: false,
            qualified: true,
            temporary_only: false,
        };
        Box::pin(async move {
            self.invalidate(caller, id);
            Ok(self
                .load_table(caller, id, TableRead::Current, form)
                .await?
                .is_some())
        })
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, read, form)
                .await?
                .map(|loaded| loaded.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        self.load_declared_with(caller, id, read, form, None)
    }

    fn load_declared_with<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            let [schema] = id.namespace.as_slice() else {
                return Ok(None);
            };
            if form.temporary_only {
                return Ok(None);
            }
            pin_without_time_travel(id, &read)?;
            if read.pin().is_some() {
                return Err(unsupported(format!(
                    "time travel on the postgres catalog {}",
                    quoted(&self.name)
                )));
            }
            let about = self.about(&[schema, &id.name]);
            let runtime = runtime(inputs.as_ref())?;
            let platform = Platform {
                client: Arc::clone(&self.client),
                caller: rest_caller(caller),
                schema: schema.clone(),
                table: id.name.clone(),
                about: about.clone(),
                runtime: runtime.clone(),
                max_wait: self.max_wait,
                ending: Arc::default(),
                // Column types do not depend on it; a scan sets the session's own.
                zone: "UTC".to_owned(),
            };
            // The analysis may run on a thread without a network driver.
            let asked = runtime.spawn(Self::describe(Arc::clone(&self.allowed), platform));
            let table = Stopping(asked)
                .await
                .map_err(|_| about.failure("the call did not finish"))??;
            let Some(table) = table else {
                return Ok(None);
            };
            let meta = TableMeta {
                ident: TableIdent {
                    catalog: id.catalog.clone(),
                    namespace: vec![table.platform.schema.clone()],
                    name: table.platform.table.clone(),
                },
                columns: columns(&table)?,
                pin: None,
                canonical: Canonical::Current,
                kind: TableKind::Table,
                file_metadata: FileMetadata::None,
                column_comments: BTreeMap::new(),
            };
            Ok(Some(LoadedDeclared::new(meta, Some(Arc::new(table)))))
        })
    }

    fn list_namespaces<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        Box::pin(async move {
            if parent.len() > 1 {
                return Ok(None);
            }
            let schemas = self
                .list(caller, self.about(&[]), RestClient::foreign_schemas)
                .await?
                .ok_or_else(|| {
                    self.about(&[])
                        .failure("the platform does not know this catalog")
                })?;
            Ok(match parent.first() {
                None => Some(schemas.into_iter().map(|schema| vec![schema]).collect()),
                // A schema holds no further namespace.
                Some(p) => schemas
                    .iter()
                    .any(|schema| schema.eq_ignore_ascii_case(p))
                    .then(Vec::new),
            })
        })
    }

    fn list_tables<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async move {
            let [schema] = namespace else {
                return Ok(None);
            };
            let asked = schema.clone();
            self.list(caller, self.about(&[schema]), move |client, caller| {
                client.foreign_tables(caller, &asked)
            })
            .await
        })
    }
}

/// A task that is stopped when nobody waits for it any more.
struct Stopping<T>(JoinHandle<T>);

impl<T> Drop for Stopping<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> std::future::Future for Stopping<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_database_reads_the_sessions_zone_as_the_engine_does() {
        for (written, expected) in [
            ("UTC", "UTC"),
            ("GMT+02:00", "<UTC>-02:00:00"),
            ("-05:30", "<UTC>+05:30:00"),
            ("Europe/Berlin", "Europe/Berlin"),
            ("PST", "America/Los_Angeles"),
        ] {
            let rules = resolve_zone(written).expect(written);
            assert_eq!(database_zone(&rules, written), expected, "{written}");
        }
    }
}
