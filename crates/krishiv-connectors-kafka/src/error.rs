// SPDX-License-Identifier: Apache-2.0
//! The errors of this connector: the registry class, its SQLSTATE and its parameters by name, from
//! which the engine builds the message its users see. The messages here are for a caller of the
//! connector without the engine.

use krishiv_connector_sdk::ConnectorError;

/// The result of this crate's functions.
pub(crate) type Result<T> = std::result::Result<T, ConnectorError>;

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
        |e, (name, value)| e.with_parameter(name, *value),
    )
}

/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE`; the texts are already quoted.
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

/// `_LEGACY_ERROR_TEMP_3206`: Spark's error for a switch that is neither `true` nor `false`.
pub(crate) fn not_a_boolean(value: &str) -> ConnectorError {
    error(
        "_LEGACY_ERROR_TEMP_3206",
        "XX000",
        format!("{value} is not a boolean string."),
        &[("value", value)],
    )
}

/// `KRISHIV_KAFKA_CLIENT_ERROR`; `reason` is already without secrets.
pub(crate) fn client(operation: &str, reason: &str) -> ConnectorError {
    error(
        "KRISHIV_KAFKA_CLIENT_ERROR",
        "08000",
        format!("The Kafka client could not {operation}: {reason}."),
        &[("operation", operation), ("reason", reason)],
    )
}

/// `INTERNAL_ERROR`.
pub(crate) fn internal(message: &str) -> ConnectorError {
    error("INTERNAL_ERROR", "XX000", message, &[("message", message)])
}

/// `KRISHIV_KAFKA_AVAILABLE_NOW_OFFSETS_LOST`.
pub(crate) fn available_now_lost(message: &str) -> ConnectorError {
    error(
        "KRISHIV_KAFKA_AVAILABLE_NOW_OFFSETS_LOST",
        "22000",
        message,
        &[("message", message)],
    )
}

/// `KAFKA_DATA_LOSS` with this subclass.
pub(crate) fn data_loss(subclass: &str, parameters: &[(&str, &str)]) -> ConnectorError {
    let named: Vec<String> = parameters
        .iter()
        .map(|(name, value)| format!("{name} {value}"))
        .collect();
    error(
        &format!("KAFKA_DATA_LOSS.{subclass}"),
        "22000",
        format!("Some data may have been lost: {}.", named.join(", ")),
        parameters,
    )
}

/// `KAFKA_MALFORMED_RECORD_TIMESTAMP`.
pub(crate) fn malformed_timestamp(
    topic: &str,
    partition: &str,
    offset: &str,
    timestamp: &str,
) -> ConnectorError {
    error(
        "KAFKA_MALFORMED_RECORD_TIMESTAMP",
        "22008",
        format!(
            "The record at the offset {offset} of {topic}-{partition} has the timestamp {timestamp}, \
             which a timestamp column cannot hold."
        ),
        &[
            ("topic", topic),
            ("partition", partition),
            ("offset", offset),
            ("timestamp", timestamp),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::engine_error;

    /// The adapter rebuilds the engine's own error from the class and its parameters: the state and
    /// the parameters given here must be the registry's.
    #[test]
    fn every_error_becomes_the_registrys() {
        let partitions = [("partitions", "Set(t-0)")];
        let errors = [
            invalid_option("'x'", "\"o\"", "\"kafka\"", "why"),
            not_a_boolean("maybe"),
            client("connect", "refused"),
            internal("broken"),
            available_now_lost("gone"),
            malformed_timestamp("t", "0", "1", "2"),
            data_loss(
                "ADDED_PARTITION_DOES_NOT_START_FROM_OFFSET_ZERO",
                &[("topicPartition", "t-0"), ("startOffset", "3")],
            ),
            data_loss(
                "PARTITIONS_DELETED_AND_GROUP_ID_CONFIG_PRESENT",
                &[
                    ("partitions", "Set(t-0)"),
                    ("groupIdConfig", "kafka.group.id"),
                ],
            ),
            data_loss("PARTITIONS_DELETED", &partitions),
            data_loss("INITIAL_OFFSET_NOT_FOUND_FOR_PARTITIONS", &partitions),
            data_loss(
                "PARTITION_OFFSET_CHANGED",
                &[
                    ("topicPartition", "t-0"),
                    ("prevOffset", "3"),
                    ("newOffset", "2"),
                ],
            ),
            data_loss(
                "COULD_NOT_READ_OFFSET_RANGE",
                &[
                    ("startOffset", "0"),
                    ("endOffset", "1"),
                    ("topicPartition", "t-0"),
                    ("groupId", "null"),
                ],
            ),
        ];
        for e in &errors {
            let engine = engine_error(e);
            assert_eq!(engine.error_class().name(), e.class);
            // Spark gives this condition no SQLSTATE, so the registry has none.
            let state = (e.class != "_LEGACY_ERROR_TEMP_3206").then_some(e.sqlstate.as_str());
            assert_eq!(engine.sql_state(), state, "{}", e.class);
            let mut given = e.parameters.clone();
            let mut rebuilt: Vec<(String, String)> = engine
                .message_parameters()
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect();
            given.sort();
            rebuilt.sort();
            assert_eq!(rebuilt, given, "{}", e.class);
        }
    }
}
