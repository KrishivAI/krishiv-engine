// SPDX-License-Identifier: Apache-2.0

//! `spark.read.format("jdbc")` over the native PostgreSQL reader, behind
//! `krishiv.experimental.jdbc`.
//!
//! The analyzer is told what a load reaches (`postgresql://host:port/database`, asked of the access
//! policy), then asks for its columns: the server describes the table and the table built from the
//! answer is kept for the planner. Nothing is dialled for a caller the policy refuses.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::config::{Config, ConfigValue, EXPERIMENTAL_JDBC, SESSION_TIME_ZONE};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_common::principal::Principal;
use krishiv_common::redact::redact;
use krishiv_common::secret::{OptionValue, SecretString, SecretValue};
use krishiv_connectors_jdbc::clock::SparkLine;
use krishiv_connectors_jdbc::connect::Target;
use krishiv_connectors_jdbc::options::{OptionError, Options};
use krishiv_connectors_jdbc::partition::{self, Partitions};
use krishiv_connectors_jdbc::read::Reader;
use krishiv_connectors_jdbc::sql::Statement;
use krishiv_connectors_jdbc::table::{AddressRule, JdbcTable, describe_error, failed, schema_of};
use krishiv_connectors_jdbc::target::{Given, targets};
use krishiv_connectors_jdbc::url;
use krishiv_io::egress::EgressPolicy;
use krishiv_kernels::datetime::resolve_zone;
use krishiv_memory::{ConsumerHandle, MemoryPool};
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::{SparkProfile, TableColumn};
use krishiv_types::DataType;

use crate::jdbc_write::{invalid, release, unsupported};
use crate::session::SessionState;

/// The largest protocol message a read accepts, as the write side.
const MAX_MESSAGE: usize = 1 << 20;

/// The options of a load and the table their columns were read into.
type Loaded = (BTreeMap<String, OptionValue>, Arc<JdbcTable>);

/// The JDBC loads of one session.
pub(crate) struct JdbcReads {
    /// Where connections run.
    pub(crate) io: tokio::runtime::Handle,
    /// The runtime's egress policy.
    pub(crate) egress: Arc<EgressPolicy>,
    /// The memory root of the runtime.
    pub(crate) memory: Arc<dyn MemoryPool>,
    /// The Spark version the session follows.
    pub(crate) profile: SparkProfile,
    /// The configuration of the session.
    pub(crate) config: Arc<Config>,
    /// Whether the session runs for the user of this process.
    local_user: bool,
    /// The tables described so far; found by the equality of their options, since a secret's
    /// debug text is redacted and two loads would look alike by it.
    loaded: Mutex<Vec<Loaded>>,
}

impl std::fmt::Debug for JdbcReads {
    /// Without the loads: their options hold passwords.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JdbcReads").finish_non_exhaustive()
    }
}

impl JdbcReads {
    /// The loads of one query of the session, under the configuration the query reads.
    pub(crate) fn for_session(state: &SessionState, config: &Arc<Config>) -> Arc<Self> {
        Arc::new(Self {
            io: state.runtime.executor.io_handle().clone(),
            egress: Arc::clone(state.runtime.egress_policy()),
            memory: Arc::clone(&state.memory),
            profile: state.profile,
            config: Arc::clone(config),
            local_user: is_local_user(&state.principal),
            loaded: Mutex::new(Vec::new()),
        })
    }

    /// The servers a load reaches, as the places the access policy is asked about. They name no
    /// user and no password.
    pub(crate) fn also_reads(
        &self,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<Vec<OptionValue>, KrishivError> {
        self.require_enabled()?;
        Ok(self
            .targets(options)?
            .iter()
            .map(|target| OptionValue::from_user("path", place(target)))
            .collect())
    }

    /// Describe the table of a load on its server and keep the table built from the answer.
    pub(crate) async fn columns(
        &self,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<Vec<TableColumn>, KrishivError> {
        self.require_enabled()?;
        let servers = self.targets(options)?;
        if servers.is_empty() {
            return Err(invalid("url", "it names no server"));
        }
        let given = reveal(options)?;
        let release = release(self.profile);
        let parsed = Options::parse(
            given.iter().map(|(k, v)| (k.as_str(), v.expose_secret())),
            release,
        )
        .map_err(|e| match e {
            OptionError::Unsupported(name) => unsupported(&format!("the JDBC option {name}")),
            OptionError::NoUrl | OptionError::Url(_) => invalid("url", &redact(&e.to_string())),
            // Some of these messages quote the value given.
            _ => invalid("options", &redact(&e.to_string())),
        })?;
        if parsed.partition_column.is_some() {
            return Err(unsupported("partitionColumn on a JDBC read"));
        }
        if !parsed.hint.is_empty() {
            return Err(unsupported("the JDBC option hint"));
        }

        let zone_name = self
            .config
            .get(&SESSION_TIME_ZONE)
            .and_then(ConfigValue::as_str)
            .unwrap_or("UTC")
            .trim()
            .to_owned();
        let zone = Arc::new(resolve_zone(&zone_name)?);
        let line = match self.profile {
            SparkProfile::V3_5 => SparkLine::V3,
            _ => SparkLine::V4,
        };
        // The rule is asked about the resolved address only: the read has no `fs.*` endpoint.
        let scope = self.egress.scope(std::iter::empty::<&str>());
        let allowed: AddressRule = Arc::new(move |ip| scope.permits(None, ip));

        // Unregistered when the handle and its reservations are gone.
        let consumer = ConsumerHandle::register(Arc::clone(&self.memory), "jdbc table", None);
        let rule = Arc::clone(&allowed);
        let request = parsed.clone();
        let statement = Statement::schema(&parsed);
        // Dropping this future aborts the task, so a cancelled query leaves no connection behind.
        let mut task = AbortOnDrop(self.io.spawn(async move {
            // The hosts in the order written, as pgjdbc: the first that takes the connection.
            let mut unreached = None;
            for server in servers {
                let rule = Arc::clone(&rule);
                let memory = consumer.reservation();
                let mut reader = match Reader::open(&server, move |ip| rule(ip), memory).await {
                    Ok(reader) => reader,
                    Err(e) => {
                        unreached = Some(failed(&server, &e));
                        continue;
                    }
                };
                let described = reader
                    .describe(&request)
                    .await
                    .map_err(|e| describe_error(&server, statement.inner(), &e))?;
                return Ok((server, described));
            }
            Err(unreached.unwrap_or_else(|| invalid("url", "it names no server")))
        }));
        let (target, described) = (&mut task.0).await.map_err(|e| {
            KrishivError::from(InternalError {
                message: format!("the connection task ended: {e}"),
            })
        })??;

        let columns = schema_of(&described, &parsed, line)
            .fields()
            .iter()
            .map(|field| {
                Ok(TableColumn::new(
                    field.name(),
                    DataType::from_arrow_field(field)?,
                    field.is_nullable(),
                ))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let one: Partitions = partition::partitions(
            None,
            None,
            &[],
            &partition::Session {
                release,
                case_sensitive: false,
                zone: zone.as_ref(),
                today: 0,
            },
        )
        .map_err(|e| invalid("numPartitions", &e.to_string()))?;
        let table = Arc::new(JdbcTable::new(
            target, allowed, parsed, &described, one, zone, line,
        ));

        let mut loaded = self.loaded.lock().unwrap_or_else(PoisonError::into_inner);
        loaded.retain(|(of, _)| of != options);
        loaded.push((options.clone(), table));
        Ok(columns)
    }

    /// The table [`Self::columns`] built for `source`.
    pub(crate) fn provider(&self, source: &ReadSource) -> Option<Arc<JdbcTable>> {
        let ReadSource::Files { options, .. } = source else {
            return None;
        };
        self.loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(of, _)| of == options)
            .map(|(_, table)| Arc::clone(table))
    }

    fn require_enabled(&self) -> Result<(), KrishivError> {
        if self
            .config
            .get(&EXPERIMENTAL_JDBC)
            .and_then(ConfigValue::as_bool)
            .unwrap_or(false)
        {
            Ok(())
        } else {
            Err(unsupported(
                "reading through JDBC without krishiv.experimental.jdbc",
            ))
        }
    }

    /// The servers the options name, in the order they are written.
    fn targets(
        &self,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<Vec<Target>, KrishivError> {
        let given = reveal(options)?;
        let properties: url::Properties = given
            .iter()
            .map(|(k, v)| (k.clone(), v.expose_secret().to_owned()))
            .collect();
        // Spark reads its own options in any case; the driver's properties stay as written.
        let address = properties
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("url"))
            .map(|(_, value)| value)
            .ok_or_else(|| invalid("url", "it is required"))?
            .to_owned();
        let os_user = os_user(self.local_user);
        let zone = self
            .config
            .get(&SESSION_TIME_ZONE)
            .and_then(ConfigValue::as_str)
            .unwrap_or("UTC");
        let found = targets(
            &address,
            &properties,
            &Given {
                os_user: &os_user,
                time_zone: zone,
                max_message: MAX_MESSAGE,
                timeout: std::time::Duration::from_secs(30),
            },
        )
        .map_err(|e| invalid("url", &e.to_string()))?;
        if found.targets.iter().any(|target| target.user.is_empty()) {
            return Err(invalid("user", "it is required"));
        }
        if found.root_file.is_some() {
            return Err(unsupported("sslrootcert on a JDBC read"));
        }
        Ok(found.targets)
    }
}

/// Whether `principal` is the user of this process.
pub(crate) fn is_local_user(principal: &Principal) -> bool {
    *principal == Principal::local_user()
}

/// The role a JDBC address that names none signs in as: the process's user, only for that user's
/// own session, else none.
pub(crate) fn os_user(local_user: bool) -> String {
    if local_user {
        std::env::var("USER").unwrap_or_default()
    } else {
        String::new()
    }
}

/// A connection task, aborted when its caller is dropped.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The option values as text; a secret reference cannot be followed yet.
fn reveal(
    options: &BTreeMap<String, OptionValue>,
) -> Result<Vec<(String, SecretString)>, KrishivError> {
    options
        .iter()
        .map(|(name, value)| {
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
            Ok((name.clone(), value))
        })
        .collect()
}

/// `postgresql://host:port/database`, the host lowercased and the database percent-encoded, so two
/// spellings of one server are one securable.
fn place(target: &Target) -> String {
    use std::fmt::Write as _;
    let host = target.host.to_ascii_lowercase();
    let mut place = if host.contains(':') {
        format!("postgresql://[{host}]:{}/", target.port)
    } else {
        format!("postgresql://{host}:{}/", target.port)
    };
    for byte in target.database.as_deref().unwrap_or_default().bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' {
            place.push(char::from(byte));
        } else {
            // Writing to a string cannot fail.
            let _ = write!(place, "%{byte:02X}");
        }
    }
    place
}

#[cfg(test)]
#[path = "jdbc_read_tests.rs"]
mod tests;
