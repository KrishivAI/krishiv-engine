// SPDX-License-Identifier: Apache-2.0
//! `df.write.format("jdbc")`: a `DataFrame` into a table of a `PostgreSQL`, `MySQL` or SQL Server
//! database (feature `jdbc`).
//!
//! The order is what keeps a failed write from costing a table. Options, column types, access and egress
//! are checked before anything is dialled, and the query is admitted before the table is touched. The table
//! is then prepared (created, truncated or recreated) over a control connection that is closed again, and
//! the rows are written by one transaction per partition ([`krishiv_connectors_jdbc::write::sink`]).
//!
//! What a caller must know: every partition commits on its own, so a job that fails can leave some of its
//! partitions in the table; and a table that was dropped to be recreated is gone if a later step fails.
//! Both are Spark's behaviour.

use std::collections::BTreeMap;
use std::fmt;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::StreamExt;
use krishiv_common::config::{ConfigValue, SESSION_TIME_ZONE};
use krishiv_common::error::{
    FailedJdbcConnection, FailedJdbcUnclassified, KrishivError, KrishivInvalidFormatOptionValue,
    KrishivUnsupportedFeature, TableOrViewAlreadyExists,
};
use krishiv_common::secret::{OptionValue, SecretString, SecretValue};
use krishiv_connectors_jdbc::clock::SparkLine;
use krishiv_connectors_jdbc::connect::Target;
use krishiv_connectors_jdbc::dialect::{self, ColumnType, Database, Dialect, TypeRules};
use krishiv_connectors_jdbc::mysql;
use krishiv_connectors_jdbc::options::Release;
use krishiv_connectors_jdbc::sqlserver;
use krishiv_connectors_jdbc::url;
use krishiv_connectors_jdbc::write::columns::{Field, Names};
use krishiv_connectors_jdbc::write::connection::{place, root_file, target};
use krishiv_connectors_jdbc::write::modes::SaveMode as TableMode;
use krishiv_connectors_jdbc::write::options::WriteOptions;
use krishiv_connectors_jdbc::write::postgres::server::Server;
use krishiv_connectors_jdbc::write::sink::{Dial, JdbcSink, Job};
use krishiv_connectors_jdbc::write::target::{Ready, Shape, TargetError, prepare};
use krishiv_connectors_jdbc::write::transaction::Insert;
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{
    MemoryTable, PhysicalPlan, TableCapabilities, TableProvider, WriteMode, WriteRequest,
};
use krishiv_exec::{ScanPushdown, Sink};

use krishiv_io::SaveMode;
use krishiv_kernels::datetime::resolve_zone;
use krishiv_memory::Reservation;
use krishiv_plan::analyzer::{Privilege, Securable, SparkProfile, TableColumn};
use krishiv_plan::{BoundColumn, ReadSource, Scan};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{DataTypeKind, DataTypeSpec};
use krishiv_types::DataType;

use crate::dataframe::DataFrame;
use crate::session::{Session, internal};

/// The format's name.
pub(crate) const JDBC: &str = "jdbc";

/// How long a rollback, a commit whose query was cancelled, or the goodbye of the control connection may
/// wait for the server.
const PATIENCE: Duration = Duration::from_secs(10);

/// Whether `format` is this one.
pub(crate) fn handles(format: &str) -> bool {
    format.eq_ignore_ascii_case(JDBC)
}

/// What a URL of a database without a driver is refused with.
const OTHER_URL: &str = "a JDBC URL other than jdbc:postgresql:, jdbc:mysql: and jdbc:sqlserver:";

/// A write whose options were read and checked. Nothing was dialled.
struct Checked {
    options: WriteOptions,
    dialect: &'static dyn Dialect,
    server: Arc<dyn Dial>,
    place: String,
    given_types: Vec<(String, ColumnType)>,
}

/// The table of a write, as the planner sees it: no rows to read, and the sink once the server's table
/// is ready.
struct JdbcTable {
    rows: MemoryTable,
    sink: Arc<OnceLock<Arc<JdbcSink>>>,
}

impl fmt::Debug for JdbcTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JdbcTable").finish_non_exhaustive()
    }
}

impl TableProvider for JdbcTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>, KrishivError> {
        self.rows.scan()
    }

    fn capabilities(&self) -> TableCapabilities {
        let mut capabilities = TableCapabilities::default();
        capabilities.batch_write = true;
        capabilities
    }

    fn writer(&self, _: &WriteRequest) -> Result<Arc<dyn Sink>, KrishivError> {
        let sink = self
            .sink
            .get()
            .ok_or_else(|| internal("a JDBC write ran before its table was ready".to_owned()))?;
        Ok(Arc::clone(sink) as Arc<dyn Sink>)
    }
}

impl Session {
    /// Writes `df` into the table the options name. With `dry`, every check that needs no server is made
    /// and nothing is dialled.
    ///
    /// # Errors
    /// A refused option, column type, address or right; the server's own refusals; the query's failure.
    pub(crate) async fn save_jdbc(
        &self,
        df: &DataFrame,
        mode: &str,
        options: &BTreeMap<String, OptionValue>,
        partition_by: &[String],
        admitted: Option<crate::query_fold::Admitted>,
        dry: bool,
    ) -> Result<(), KrishivError> {
        let mode = match SaveMode::parse(mode)? {
            SaveMode::Append => TableMode::Append,
            SaveMode::Overwrite => TableMode::Overwrite,
            SaveMode::ErrorIfExists => TableMode::ErrorIfExists,
            SaveMode::Ignore => TableMode::Ignore,
        };
        if !partition_by.is_empty() {
            return Err(unsupported("partitionBy on a JDBC write"));
        }
        let analysis = df.action_analysis().await?;
        let config = &analysis.env.config;
        // A key promises that a second run writes nothing, which these transactions cannot keep.
        if crate::session::writes::write_idempotency_key(config, options)?.is_some() {
            return Err(unsupported("an idempotency key on a JDBC write"));
        }
        let checked = self.check_jdbc(options)?;
        let columns: Vec<TableColumn> = analysis
            .analyzed
            .output
            .iter()
            .map(|c| {
                TableColumn::new(
                    c.name.clone(),
                    krishiv_plan::without_generated_marker(&c.data_type),
                    c.nullable,
                )
            })
            .collect();
        let fields: Vec<Field> = columns
            .iter()
            .map(|c| Field {
                name: c.name.clone(),
                column_type: column_type(&c.data_type),
                nullable: c.nullable,
            })
            .collect();
        let zone_name = config
            .get(&SESSION_TIME_ZONE)
            .and_then(ConfigValue::as_str)
            .unwrap_or("UTC")
            .trim()
            .to_owned();
        let zone = resolve_zone(&zone_name)?;
        // The rights to change the table and to create it, for every mode: which of the two a mode needs is
        // known only once the server was asked, and nothing is dialled for a caller without them.
        let securable = Securable::Path(OptionValue::from_user("path", &checked.place));
        self.authorize_securable(
            &securable,
            &[Privilege::Modify, Privilege::Create],
            StatementClass::Write,
        )
        .await?;

        let sink = Arc::new(OnceLock::new());
        let (scan, rows) = self.jdbc_rows(df, &columns, Arc::clone(&sink))?;
        let planned = rows.action_analysis().await?;
        let env = &planned.env;
        let (_, physical) = self.physical(&planned.analyzed, env).await?;
        // Spark coalesces the rows to `numPartitions`. One partition can be kept to; a higher number cannot
        // (as for `coalesce(n)`), and the threads of the engine decide.
        let one = checked.options.common.num_partitions == Some(1);
        let physical = if one || planned.analyzed.single_partition {
            physical.map(PhysicalPlan::gathered)
        } else {
            physical
        };
        if dry {
            return Ok(());
        }

        let mut admitted = Some(match admitted {
            Some(admitted) => admitted,
            None => self.admit_query(env, false, StatementClass::Write).await?,
        });
        let written = async {
            let Checked {
                options,
                dialect,
                server,
                place,
                given_types,
            } = checked;
            let timeout = u64::try_from(options.common.query_timeout)
                .ok()
                .filter(|s| *s > 0)
                .map(Duration::from_secs);
            let dial = server;
            let options = Arc::new(options);
            let rules = TypeRules {
                release: release(self.state.profile),
                legacy: false,
            };
            let types = fields.iter().map(|f| f.column_type.clone()).collect();
            let ready = self
                .prepare_jdbc(Prepare {
                    dial: Arc::clone(&dial),
                    dialect,
                    options: Arc::clone(&options),
                    mode,
                    fields,
                    given_types,
                    names: Names {
                        case_sensitive: env.analysis.conf.case_sensitive,
                    },
                    rules,
                    place: place.clone(),
                })
                .await?;
            if let Some(reason) = ready.comment_failed {
                tracing::warn!(%reason, "the comment of a JDBC table was not set");
            }
            let Some(names) = ready.columns else {
                // `ignore` found the table: nothing is written.
                return Ok(());
            };
            let write_id = crate::session::job_uuid();
            let filled = sink.set(Arc::new(JdbcSink::new(Job {
                dial,
                insert: Arc::new(Insert {
                    dialect,
                    table: options.table.clone(),
                    names,
                    types,
                    batch_size: options.batch_size,
                }),
                isolation: options.isolation,
                zone,
                zone_name,
                line: match self.state.profile {
                    SparkProfile::V3_5 => SparkLine::V3,
                    _ => SparkLine::V4,
                },
                timeout,
                patience: PATIENCE,
                place,
                write_id: write_id.clone(),
            })));
            if filled.is_err() {
                return Err(internal("a JDBC write was prepared twice".to_owned()));
            }
            let mut request = WriteRequest::new(
                WriteMode::Append,
                options.table.clone(),
                Arc::clone(physical.schema()),
            );
            request.write_id = Some(write_id);
            let plan =
                physical.map(|p| p.into_table_write(scan, TableWriteRequest::Write(request)));
            let worker = self.worker(env);
            let (rows, _, _) = self
                .run_on_query_logged(&plan, worker, env, false, admitted.take())
                .await?;
            let mut rows = crate::run_site::resolve_sites(rows, env);
            while let Some(batch) = rows.next().await {
                batch?;
            }
            Ok(())
        }
        .await;
        // A write that ended before its query ran settles the admitted row itself.
        if let Some(unrun) = admitted.take() {
            match &written {
                Ok(()) => unrun.finish_ok(),
                Err(error) => unrun.fail(error),
            }
        }
        written
    }

    /// Reads the options and refuses what needs no server to be refused.
    fn check_jdbc(&self, options: &BTreeMap<String, OptionValue>) -> Result<Checked, KrishivError> {
        let mut revealed = Vec::with_capacity(options.len());
        for (name, value) in options {
            let value = match value {
                OptionValue::Plain(text) => SecretString::new(text.clone()),
                OptionValue::Url(address) => address.expose_secret(),
                OptionValue::Secret(SecretValue::Inline(secret)) => secret.clone(),
                OptionValue::Secret(SecretValue::Reference { .. }) => {
                    return Err(unsupported(&format!(
                        "a secret reference in the JDBC option {name}"
                    )));
                }
            };
            revealed.push((name.as_str(), value));
        }
        let given: Vec<(&str, &str)> = revealed
            .iter()
            .map(|(name, value)| (*name, value.expose_secret()))
            .collect();
        let parsed = WriteOptions::parse(given.iter().copied(), release(self.state.profile))
            .map_err(|e| invalid("options", &e.to_string()))?;
        let address = &parsed.common.url;
        // As in Spark, where no registered driver takes such a URL.
        let dialect = dialect::of(address).ok_or_else(|| invalid("url", "No suitable driver"))?;
        // Every option is a connection property too, as Spark hands them to the driver.
        let properties: url::Properties = given
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        let given_types = match &parsed.create_table_column_types {
            Some(text) => self.given_types(text)?,
            None => Vec::new(),
        };
        let (server, place) = self.server_of(dialect.database(), address, &properties)?;
        Ok(Checked {
            dialect,
            server,
            place,
            given_types,
            options: parsed,
        })
    }

    /// The server `address` names, not dialled yet, and the text its access is granted on. The URL may
    /// hold a password: messages name the option only.
    fn server_of(
        &self,
        database: Database,
        address: &str,
        properties: &url::Properties,
    ) -> Result<(Arc<dyn Dial>, String), KrishivError> {
        let scope = self
            .state
            .runtime
            .egress_policy()
            .scope(std::iter::empty::<&str>());
        match database {
            Database::PostgreSql => {
                let address = self.postgres_address(address, properties, invalid)?;
                let server = Server {
                    target: Arc::new(address.target),
                    allowed: address.allowed,
                };
                Ok((Arc::new(server), address.place))
            }
            Database::MySql => {
                let target = mysql::url::resolve(address, properties).map_err(|e| match e {
                    mysql::url::UrlError::Unsupported(_) | mysql::url::UrlError::Hosts => {
                        unsupported(&e.to_string())
                    }
                    _ => invalid("url", &e.to_string()),
                })?;
                let (host, place) = (target.host.clone(), target.place());
                let server = mysql::server::Server {
                    target: Arc::new(target),
                    allowed: Arc::new(move |ip| scope.permits(Some(&host), ip)),
                };
                Ok((Arc::new(server), place))
            }
            Database::SqlServer => {
                let target = sqlserver::url::resolve(address, properties).map_err(|e| match e {
                    sqlserver::url::UrlError::Unsupported(_)
                    | sqlserver::url::UrlError::Instance => unsupported(&e.to_string()),
                    _ => invalid("url", &e.to_string()),
                })?;
                let (host, place) = (target.host.clone(), target.place());
                let server = sqlserver::server::Server {
                    target: Arc::new(target),
                    allowed: Arc::new(move |ip| scope.permits(Some(&host), ip)),
                };
                Ok((Arc::new(server), place))
            }
            Database::Oracle => Err(unsupported(OTHER_URL)),
        }
    }

    /// The PostgreSQL server `address` names, not dialled yet. `invalid` makes the error of a refused option.
    pub(crate) fn postgres_address(
        &self,
        address: &str,
        properties: &url::Properties,
        invalid: fn(&str, &str) -> KrishivError,
    ) -> Result<PostgresAddress, KrishivError> {
        let local = crate::jdbc_read::is_local_user(&self.state.principal);
        let user = crate::jdbc_read::os_user(local);
        let resolved =
            url::resolve(address, properties, &user).map_err(|e| invalid("url", &e.to_string()))?;
        if resolved.get("user").is_none_or(str::is_empty) {
            return Err(invalid("user", "it is required"));
        }
        // It would make the engine read a file of its own machine for the caller.
        if root_file(&resolved).is_some() {
            return Err(unsupported("the JDBC connection property sslrootcert"));
        }
        let place = place(&resolved).map_err(|e| unsupported(&e.to_string()))?;
        let target = target(&resolved, Vec::new()).map_err(|e| unsupported(&e.to_string()))?;
        let scope = self
            .state
            .runtime
            .egress_policy()
            .scope(std::iter::empty::<&str>());
        let host = target.host.clone();
        Ok(PostgresAddress {
            target,
            place,
            allowed: Arc::new(move |ip| scope.permits(Some(&host), ip)),
        })
    }

    /// `createTableColumnTypes`: a column list whose `CHAR` and `VARCHAR` lengths reach the server.
    fn given_types(&self, text: &str) -> Result<Vec<(String, ColumnType)>, KrishivError> {
        krishiv_sql::parse_table_schema(text, &self.parser_options())?
            .into_iter()
            .map(|field| {
                let data_type = match character(&field.data_type) {
                    Some(data_type) => data_type,
                    None => {
                        let data_type = field.data_type.to_data_type()?;
                        column_type(&data_type).ok_or_else(|| {
                            unsupported(&format!(
                                "the type of column {} in createTableColumnTypes",
                                field.name.value
                            ))
                        })?
                    }
                };
                Ok((field.name.value, data_type))
            })
            .collect()
    }

    /// The rows of `df`, planned together with a hidden table that the write targets.
    fn jdbc_rows(
        &self,
        df: &DataFrame,
        columns: &[TableColumn],
        sink: Arc<OnceLock<Arc<JdbcSink>>>,
    ) -> Result<(Scan, DataFrame), KrishivError> {
        let fields = columns
            .iter()
            .map(|c| c.data_type.to_arrow_field(&c.name, c.nullable))
            .collect::<Vec<_>>();
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        let table: Arc<dyn TableProvider> = Arc::new(JdbcTable {
            rows: MemoryTable::new(schema, Vec::new()),
            sink,
        });
        let (name, entry) = self
            .state
            .catalog
            .put_hidden_provider(columns.to_vec(), table);
        let scan = Scan {
            variant_requests: Vec::new(),
            source: ReadSource::Table {
                time_travel: None,
                name: vec![name],
                options: BTreeMap::new(),
            },
            output: columns
                .iter()
                .zip(0_u64..)
                .map(|(c, i)| BoundColumn {
                    id: krishiv_plan::AttrId(i),
                    name: c.name.clone(),
                    data_type: c.data_type.clone(),
                    nullable: c.nullable,
                })
                .collect(),
            version: None,
        };
        // No rows of the hidden table: its scan makes the query load it, so the write finds its target.
        let mut hidden = DataFrame::new(
            self.clone(),
            Arc::new(krishiv_plan::LogicalPlan::new(
                krishiv_plan::PlanNode::Scan(scan.clone()),
            )),
        );
        hidden.keep.push(entry);
        // `df` itself, not its plan alone: its observations go with it.
        let rows = df.union(&hidden.limit(0));
        Ok((scan, rows))
    }

    /// Makes the server's table ready over a connection of its own, which is closed before the rows are
    /// written: a server with few connections left has it back for them.
    async fn prepare_jdbc(&self, work: Prepare) -> Result<Ready, KrishivError> {
        let pool = Arc::clone(&self.state.memory);
        let consumer = pool.register("jdbc table", None);
        let memory = Reservation::new(pool, consumer);
        let io = self.state.runtime.executor.io_handle();
        let failed = {
            let place = work.place.clone();
            move |message: String| -> KrishivError {
                FailedJdbcUnclassified {
                    url: place.clone(),
                    message,
                }
                .into()
            }
        };
        let dial = Arc::clone(&work.dial);
        let mut dialling = Task(io.spawn(async move { dial.dial(memory).await }));
        let dialled = (&mut dialling.0)
            .await
            .map_err(|e| internal(format!("the JDBC connection task ended: {e}")))?
            .map_err(|e| {
                KrishivError::from(FailedJdbcConnection {
                    url: work.place.clone(),
                })
                .with_cause(failed(e.to_string()))
            })?;
        // From here a cancel reaches the write through its query: the table may be dropped next.
        crate::action::commit_point();
        let table = work.options.table.clone();
        let mut preparing = Task(io.spawn(async move {
            let mut session = dialled.session;
            let shape = Shape {
                fields: &work.fields,
                given_types: &work.given_types,
                names: work.names,
                rules: work.rules,
            };
            let ready = prepare(&mut *session, work.dialect, &work.options, work.mode, shape).await;
            // How it ends says nothing about the statements, which are over.
            session.close().await;
            ready
        }));
        (&mut preparing.0)
            .await
            .map_err(|e| internal(format!("the JDBC table task ended: {e}")))?
            .map_err(|e| match e {
                TargetError::AlreadyExists(_) => TableOrViewAlreadyExists {
                    relation_name: table,
                }
                .into(),
                other => failed(other.to_string()),
            })
    }
}

/// A PostgreSQL server that was not dialled yet.
pub(crate) struct PostgresAddress {
    pub(crate) target: Target,
    /// The secret-free text its access is granted on.
    pub(crate) place: String,
    /// Whether the egress policy lets an address be dialled.
    pub(crate) allowed: Arc<dyn Fn(IpAddr) -> bool + Send + Sync>,
}

/// What [`Session::prepare_jdbc`] needs.
struct Prepare {
    dial: Arc<dyn Dial>,
    dialect: &'static dyn Dialect,
    options: Arc<WriteOptions>,
    mode: TableMode,
    fields: Vec<Field>,
    given_types: Vec<(String, ColumnType)>,
    names: Names,
    rules: TypeRules,
    place: String,
}

/// A task that ends with its caller.
struct Task<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// A refused option. The value is left out: a URL or an option may hold a password.
pub(crate) fn invalid(option: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: "(not shown)".to_owned(),
        option: format!("\"{option}\""),
        format: format!("\"{JDBC}\""),
        reason: reason.to_owned(),
    }
    .into()
}

/// The Spark release whose option and type rules apply; 3.5 reads them as 4.0.
pub(crate) fn release(profile: SparkProfile) -> Release {
    match profile {
        SparkProfile::V3_5 | SparkProfile::V4_0 => Release::V4_0,
        SparkProfile::V4_1 => Release::V4_1,
        SparkProfile::V4_2 => Release::V4_2,
        _ => Release::V4_3,
    }
}

/// `CHAR(n)` or `VARCHAR(n)` as written, which the engine's own types do not keep.
fn character(spec: &DataTypeSpec) -> Option<ColumnType> {
    let DataTypeKind::Primitive { name, args } = &spec.kind else {
        return None;
    };
    let [length] = args.as_slice() else {
        return None;
    };
    let length = length.parse().ok()?;
    match name.as_str() {
        "char" | "character" => Some(ColumnType::Char(length)),
        "varchar" => Some(ColumnType::Varchar(length)),
        _ => None,
    }
}

/// The connector's name for an engine type, or nothing for a type no server column stores.
pub(crate) fn column_type(data_type: &DataType) -> Option<ColumnType> {
    Some(match data_type {
        DataType::Boolean => ColumnType::Boolean,
        DataType::Byte => ColumnType::Byte,
        DataType::Short => ColumnType::Short,
        DataType::Integer => ColumnType::Int,
        DataType::Long => ColumnType::Long,
        DataType::Float => ColumnType::Float,
        DataType::Double => ColumnType::Double,
        DataType::Decimal(d) => ColumnType::Decimal(d.precision(), i8::try_from(d.scale()).ok()?),
        DataType::String | DataType::CollatedString(_) => ColumnType::String,
        DataType::Binary => ColumnType::Binary,
        DataType::Date => ColumnType::Date,
        DataType::Timestamp => ColumnType::Timestamp,
        DataType::TimestampNtz => ColumnType::TimestampNtz,
        DataType::Time { precision } => ColumnType::Time(*precision),
        DataType::TimestampNanos { precision } | DataType::TimestampNtzNanos { precision } => {
            ColumnType::TimestampNanos(*precision)
        }
        DataType::Array(array) => ColumnType::Array(Box::new(column_type(array.element_type())?)),
        _ => return None,
    })
}
