// SPDX-License-Identifier: Apache-2.0
//! The options of a PostgreSQL change stream.
//!
//! The first group belongs to the slot, and every table of a pipeline gives the same values ([`SlotOptions`] can be
//! compared); `table` and `tableSchema` name one table. Names are case-insensitive, sizes are in bytes. There is no
//! option for the name of a slot: it follows from the pipeline ([`object_name`]).
//!
//! An option that this module does not know is left to the caller. TLS and the check of the address are the
//! caller's too, with the socket.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use krishiv_connector_sdk::{ConnectorError, Secret};

use super::client::SignIn;
use super::create::{PublicationChoice, TableName, object_name};
use super::feed::FeedLimits;
use crate::error::{REDACTED, invalid_option};

/// The name of the format in errors.
const FORMAT: &str = "postgres-cdc";

/// The server's host name or address.
pub const HOST: &str = "host";
/// The server's port; 5432 when absent.
pub const PORT: &str = "port";
/// The role to sign in with.
pub const USER: &str = "user";
/// Its password.
pub const PASSWORD: &str = "password";
/// The database with the tables.
pub const DATABASE: &str = "database";
/// The pipeline's id: the slot, and a managed publication, are named after it.
pub const PIPELINE_ID: &str = "pipelineId";
/// A publication that the customer manages. The engine manages its own when absent.
pub const PUBLICATION: &str = "publication";
/// Warn when the slot holds back more log than this on the server. No such warning when absent.
pub const SLOT_LOG_WARNING_BYTES: &str = "slotLogWarningBytes";
/// Stop reading while the files that tables still need have this size.
pub const SPOOL_BYTES: &str = "spoolBytes";
/// The most log in one segment, unless one transaction is larger.
pub const SEGMENT_LOG_BYTES: &str = "segmentLogBytes";
/// Write rows to a file when those in memory have this size.
pub const BATCH_BYTES: &str = "batchBytes";
/// The longest wait for a segment to fill, in milliseconds.
pub const SEGMENT_LINGER_MS: &str = "segmentLingerMs";
/// The table's name, as the server stores it: without quotes, and in its exact case.
pub const TABLE: &str = "table";
/// The schema of the table; `public` when absent.
pub const TABLE_SCHEMA: &str = "tableSchema";
/// What happened to the columns of the table that are gone, as a JSON object: the old name to the new one, or to `null`
/// to read NULL. For [`PostgresSource::with_columns`](super::source::PostgresSource::with_columns).
pub const COLUMN_MAPPING: &str = "columnMapping";

const DEFAULT_PORT: u16 = 5432;
const DEFAULT_SPOOL_BYTES: u64 = 8 << 30;
const DEFAULT_SEGMENT_LOG_BYTES: u64 = 64 << 20;
const DEFAULT_BATCH_BYTES: usize = 16 << 20;
const DEFAULT_LINGER_MS: u64 = 1_000;

/// The options that all tables of a slot share. `Debug` leaves the password out.
#[derive(Debug, Clone)]
pub struct SlotOptions {
    /// [`HOST`].
    pub host: String,
    /// [`PORT`].
    pub port: u16,
    /// [`USER`].
    pub user: String,
    /// [`PASSWORD`].
    pub password: Secret,
    /// [`DATABASE`].
    pub database: String,
    /// [`PIPELINE_ID`].
    pub pipeline: String,
    /// [`PUBLICATION`].
    pub publication: PublicationChoice,
    /// [`SLOT_LOG_WARNING_BYTES`], for [`SlotStatus::warnings`](super::server::SlotStatus::warnings).
    pub slot_log_warning: Option<u64>,
    /// [`SPOOL_BYTES`].
    pub spool_bytes: u64,
    /// [`SEGMENT_LOG_BYTES`].
    pub segment_log_bytes: u64,
    /// [`BATCH_BYTES`].
    pub batch_bytes: usize,
    /// [`SEGMENT_LINGER_MS`].
    pub linger: Duration,
}

impl PartialEq for SlotOptions {
    fn eq(&self, other: &Self) -> bool {
        // Every field is named, so that a new one cannot be left out.
        let Self {
            host,
            port,
            user,
            password,
            database,
            pipeline,
            publication,
            slot_log_warning,
            spool_bytes,
            segment_log_bytes,
            batch_bytes,
            linger,
        } = self;
        *host == other.host
            && *port == other.port
            && *user == other.user
            && password.expose() == other.password.expose()
            && *database == other.database
            && *pipeline == other.pipeline
            && *publication == other.publication
            && *slot_log_warning == other.slot_log_warning
            && *spool_bytes == other.spool_bytes
            && *segment_log_bytes == other.segment_log_bytes
            && *batch_bytes == other.batch_bytes
            && *linger == other.linger
    }
}

impl Eq for SlotOptions {}

impl SlotOptions {
    /// Reads the options of a slot.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when a needed option is absent or a value does not fit. The password is
    /// never in it.
    pub fn parse(options: &BTreeMap<String, String>) -> Result<Self, ConnectorError> {
        let pipeline = needed(options, PIPELINE_ID)?;
        object_name(pipeline).map_err(|e| invalid(PIPELINE_ID, pipeline, &e.to_string()))?;
        let publication = match get(options, PUBLICATION) {
            Some(_) => PublicationChoice::Provided(needed(options, PUBLICATION)?.to_owned()),
            None => PublicationChoice::Managed,
        };
        Ok(Self {
            host: needed(options, HOST)?.to_owned(),
            port: number(options, PORT)?.unwrap_or(DEFAULT_PORT),
            user: needed(options, USER)?.to_owned(),
            password: Secret::new(needed(options, PASSWORD)?),
            database: needed(options, DATABASE)?.to_owned(),
            pipeline: pipeline.to_owned(),
            publication,
            slot_log_warning: number(options, SLOT_LOG_WARNING_BYTES)?,
            spool_bytes: number(options, SPOOL_BYTES)?.unwrap_or(DEFAULT_SPOOL_BYTES),
            segment_log_bytes: number(options, SEGMENT_LOG_BYTES)?
                .unwrap_or(DEFAULT_SEGMENT_LOG_BYTES),
            batch_bytes: number(options, BATCH_BYTES)?.unwrap_or(DEFAULT_BATCH_BYTES),
            linger: Duration::from_millis(
                number(options, SEGMENT_LINGER_MS)?.unwrap_or(DEFAULT_LINGER_MS),
            ),
        })
    }

    /// Who signs in. `application_name` is what the server shows for the connection.
    #[must_use]
    pub fn sign_in<'a>(&'a self, application_name: &'a str) -> SignIn<'a> {
        SignIn {
            user: &self.user,
            password: self.password.expose().as_bytes(),
            database: &self.database,
            application_name,
        }
    }

    /// The limits of the slot's reader. `status_every` depends on the server
    /// ([`Identity::status_every`](super::server::Identity::status_every)).
    #[must_use]
    pub fn limits(&self, status_every: Duration) -> FeedLimits {
        FeedLimits {
            segment_log_bytes: self.segment_log_bytes,
            batch_bytes: self.batch_bytes,
            spool_bytes: self.spool_bytes,
            linger: self.linger,
            status_every,
        }
    }
}

/// Reads which table a stream follows.
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when [`TABLE`] is absent, or one of the two is empty.
pub fn table(options: &BTreeMap<String, String>) -> Result<TableName, ConnectorError> {
    let schema = match get(options, TABLE_SCHEMA) {
        Some(_) => needed(options, TABLE_SCHEMA)?,
        None => "public",
    };
    Ok(TableName {
        schema: schema.to_owned(),
        name: needed(options, TABLE)?.to_owned(),
    })
}

/// Reads [`COLUMN_MAPPING`]; empty when absent. Whether it fits the table is checked by the source.
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when the value is not a JSON object of names to names or `null`.
pub fn columns(
    options: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Option<String>>, ConnectorError> {
    let Some(value) = get(options, COLUMN_MAPPING) else {
        return Ok(BTreeMap::new());
    };
    serde_json::from_str(value).map_err(|_| {
        invalid(
            COLUMN_MAPPING,
            value,
            "it must be a JSON object of old column names to new ones, or to null for a dropped column",
        )
    })
}

fn get<'a>(options: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    let mut all = options.iter();
    all.find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn needed<'a>(
    options: &'a BTreeMap<String, String>,
    name: &str,
) -> Result<&'a str, ConnectorError> {
    match get(options, name) {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err(invalid(name, "", "it is needed and must not be empty")),
    }
}

/// A whole number above zero: no size, time or port here can be zero.
fn number<T: FromStr + Default + PartialEq>(
    options: &BTreeMap<String, String>,
    name: &str,
) -> Result<Option<T>, ConnectorError> {
    let Some(value) = get(options, name) else {
        return Ok(None);
    };
    match value.trim().parse::<T>() {
        Ok(number) if number != T::default() => Ok(Some(number)),
        _ => Err(invalid(
            name,
            value,
            "it must be a whole number above zero, without a unit, and not too large",
        )),
    }
}

fn invalid(name: &str, value: &str, reason: &str) -> ConnectorError {
    // No caller passes the password today; this keeps it so.
    let value = if name == PASSWORD { REDACTED } else { value };
    invalid_option(
        &format!("'{value}'"),
        &format!("\"{name}\""),
        &format!("\"{FORMAT}\""),
        reason,
    )
}

#[cfg(test)]
#[path = "options_tests.rs"]
mod tests;
