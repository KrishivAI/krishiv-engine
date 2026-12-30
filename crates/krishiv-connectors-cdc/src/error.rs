// SPDX-License-Identifier: Apache-2.0
//! The errors of this connector: the registry class, its SQLSTATE and its parameters by name, from which the engine
//! builds the message its users see. The messages here are for a caller of the connector without the engine.
#![cfg_attr(
    not(feature = "postgres-cdc"),
    expect(
        dead_code,
        reason = "only the position's two are used without PostgreSQL"
    )
)]

use krishiv_connector_sdk::ConnectorError;

/// The result of this crate's functions.
pub(crate) type Result<T, E = ConnectorError> = std::result::Result<T, E>;

/// What an error shows in the place of a value that may be a secret, as the engine writes it.
pub(crate) const REDACTED: &str = "*********(redacted)";

/// An error of `class` with these parameters.
fn error(
    class: &str,
    sqlstate: &str,
    message: impl Into<String>,
    parameters: &[(&str, &str)],
) -> ConnectorError {
    parameters.iter().fold(
        ConnectorError::other(class, sqlstate, message),
        |error, (name, value)| error.with_parameter(name, *value),
    )
}

/// The value of an option does not fit. All four are written as they are, so the caller quotes them.
pub(crate) fn invalid_option(
    value: &str,
    option: &str,
    format: &str,
    reason: &str,
) -> ConnectorError {
    error(
        "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
        "22023",
        format!("The value {value} of the option {option} is invalid: {reason}."),
        &[
            ("value", value),
            ("option", option),
            ("format", format),
            ("reason", reason),
        ],
    )
}

/// A mistake of the caller or of this crate.
pub(crate) fn internal(message: &str) -> ConnectorError {
    error("INTERNAL_ERROR", "XX000", message, &[("message", message)])
}

/// The server or the spool failed; the query can be started again.
pub(crate) fn failed(reason: &str) -> ConnectorError {
    error(
        "KRISHIV_POSTGRES_CDC_FAILED",
        "58000",
        format!("Reading changes from PostgreSQL failed: {reason}."),
        &[("reason", reason)],
    )
}

/// The changes between `position` and `start` are lost.
pub(crate) fn gap(table: &str, position: &str, start: &str) -> ConnectorError {
    error(
        "KRISHIV_POSTGRES_CDC_GAP",
        "55000",
        format!(
            "The table {table} was read up to {position}, but the changes from PostgreSQL start at {start}."
        ),
        &[("table", table), ("position", position), ("start", start)],
    )
}

/// The table has other columns after `position`.
pub(crate) fn schema_changed(table: &str, position: &str, columns: &str) -> ConnectorError {
    error(
        "KRISHIV_POSTGRES_CDC_SCHEMA_CHANGED",
        "55000",
        format!("The columns of the PostgreSQL table {table} changed after {position}: {columns}."),
        &[
            ("table", table),
            ("position", position),
            ("columns", columns),
        ],
    )
}

/// The table cannot be read after `position`; others go on.
pub(crate) fn table_stopped(table: &str, position: &str, reason: &str) -> ConnectorError {
    error(
        "KRISHIV_POSTGRES_CDC_TABLE_STOPPED",
        "55000",
        format!("The PostgreSQL table {table} cannot be read after {position}: {reason}."),
        &[("table", table), ("position", position), ("reason", reason)],
    )
}

/// The target does not continue where the stream's checkpoint ends.
pub(crate) fn history_gap(source: &str, table: &str, reason: &str) -> ConnectorError {
    error(
        "KRISHIV_INGEST_HISTORY_GAP",
        "55000",
        format!("The stream from {source} cannot go on in the table {table}: {reason}."),
        &[("source", source), ("table", table), ("reason", reason)],
    )
}

/// The target has rows, and no position of this stream.
pub(crate) fn target_not_empty(table: &str, source: &str) -> ConnectorError {
    error(
        "KRISHIV_INGEST_TARGET_NOT_EMPTY",
        "55000",
        format!(
            "The table {table} has rows, but its history has no position of the stream from {source}."
        ),
        &[("table", table), ("source", source)],
    )
}

#[cfg(test)]
#[path = "error_tests.rs"]
mod tests;
