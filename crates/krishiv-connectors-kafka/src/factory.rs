// SPDX-License-Identifier: Apache-2.0
//! `readStream.format("kafka")`: the [`StreamSourceFactory`] a binary registers on its engine runtime
//! (feature `session`).
//!
//! It refuses what the runtime's operator has not allowed. krafka dials brokers itself, past the
//! engine's egress policy, so no Kafka source is built while that policy is enforced; and a server
//! refuses the client options that name files on its own disk.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    KrishivConnectorInvalidOption, KrishivConnectorUnavailable, KrishivError,
};
use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_connector_sdk as sdk;
use krishiv_connector_sdk::{BoxFuture, ConnectorError, ContextHost, Lease, StreamContext};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::stream_sources::{
    BuiltStreamSource, StreamSourceDeps, StreamSourceFactory, exposed_options,
};
use krishiv_stream::connector::{ConnectorSource, stream_context};
use krishiv_types::stream::SourceId;
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use crate::KafkaSource;
use crate::options::{FORMAT, KafkaOptions, Strategy, client_option};

/// Spark's `require` in `KafkaSourceProvider.sourceSchema`, with the prefix Scala puts before it.
const FIXED_SCHEMA: &str =
    "requirement failed: Kafka source has a fixed schema and cannot be set with a custom one";

/// What stands for a secret reference that has no value yet.
const UNRESOLVED: &str = "secret";

/// Builds the sources of `readStream.format("kafka")`.
#[derive(Debug, Clone, Copy, Default)]
pub struct KafkaSourceFactory;

impl StreamSourceFactory for KafkaSourceFactory {
    fn name(&self) -> &str {
        FORMAT
    }

    fn schema(
        &self,
        options: &BTreeMap<String, OptionValue>,
        user_schema: Option<&StructType>,
    ) -> Result<StructType, KrishivError> {
        let given = options;
        let mut options = checkable_options(given)?;
        if user_schema.is_some() {
            // Spark checks the options, then the schema, then `includeHeaders`.
            options.retain(|k, _| !k.eq_ignore_ascii_case("includeHeaders"));
            parse(given, &options)?;
            return Err(invalid(FIXED_SCHEMA));
        }
        Ok(kafka_columns(parse(given, &options)?.include_headers))
    }

    fn build(
        &self,
        id: SourceId,
        options: &BTreeMap<String, OptionValue>,
        deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        if deps.egress.enforced() {
            return Err(unavailable(
                "its client connects to the brokers directly and cannot follow the egress policy \
                 (krishiv.io.egress.*) this process enforces.",
            ));
        }
        if deps.mode == DeclMode::Server
            && let Some(option) = options.iter().find_map(|(k, v)| names_local_file(k, v))
        {
            return Err(unavailable(&format!(
                "the option {option} names a file on the server."
            )));
        }
        let given = options;
        let options = exposed_options(FORMAT, given)?;
        let parsed = parse(given, &options)?;
        let description = format!("KafkaV2[{}]", strategy_text(&parsed.strategy, &options));
        let secrets = as_secrets(given, &options);
        let source = KafkaSource::try_new(&options, &context())
            .map_err(|e| krishiv_exec::connector::krishiv_error(FORMAT, &secrets, &e))?;
        let source = ConnectorSource::new(id, FORMAT, secrets, Arc::new(source));
        let built = BuiltStreamSource::new(Arc::new(source), description);
        Ok(match parsed.max_offsets_per_trigger {
            Some(max) => built.with_read_limit(format!("MaxRows: {max}")),
            None => built,
        })
    }
}

/// The columns `load()` shows: the engine's types of the source's own Arrow schema.
fn kafka_columns(include_headers: bool) -> StructType {
    let header = StructType::new([
        StructField::new("key", DataType::String, true),
        StructField::new("value", DataType::Binary, true),
    ]);
    let headers = DataType::Array(Arc::new(ArrayType::new(DataType::Struct(header), true)));
    let columns = [
        ("key", DataType::Binary),
        ("value", DataType::Binary),
        ("topic", DataType::String),
        ("partition", DataType::Integer),
        ("offset", DataType::Long),
        ("timestamp", DataType::Timestamp),
        ("timestampType", DataType::Integer),
    ];
    let headers = include_headers.then_some(("headers", headers));
    StructType::new(
        columns
            .into_iter()
            .chain(headers)
            .map(|(name, data_type)| StructField::new(name, data_type, true)),
    )
}

/// The checked options, with the engine's own error for a bad one.
fn parse(
    given: &BTreeMap<String, OptionValue>,
    options: &BTreeMap<String, String>,
) -> Result<KafkaOptions, KrishivError> {
    KafkaOptions::parse(options, &context()).map_err(|e| {
        krishiv_exec::connector::krishiv_error(FORMAT, &as_secrets(given, options), &e)
    })
}

/// The options an error is reported with: the values `given` as secrets are taken out of its text.
/// Other `kafka.*` values are not: the connector's errors never show an option's value, and hiding
/// a short one (a group id, `true`) would cut it out of Spark's messages.
fn as_secrets(
    given: &BTreeMap<String, OptionValue>,
    options: &BTreeMap<String, String>,
) -> sdk::Options {
    let mut all = sdk::Options::new();
    for (name, value) in options {
        let value = match given.get(name) {
            Some(OptionValue::Plain(_)) => sdk::OptionValue::Plain(value.clone()),
            // A reference that is not resolved yet stands as a fixed text, which is no secret.
            Some(OptionValue::Secret(SecretValue::Reference { .. })) if value == UNRESOLVED => {
                sdk::OptionValue::Plain(value.clone())
            }
            _ => sdk::OptionValue::Secret(sdk::Secret::new(value.as_str())),
        };
        all.insert(name, value);
    }
    all
}

/// The engine's services for a source built outside a task: Java patterns, time strings and
/// redaction, which are all the Kafka source uses.
fn context() -> StreamContext {
    stream_context(Arc::new(NoTask))
}

/// The host of a source that no task runs yet.
struct NoTask;

impl ContextHost for NoTask {
    fn cancelled(&self) -> BoxFuture<'static, ()> {
        Box::pin(std::future::pending())
    }

    fn run_blocking(
        &self,
        _: Box<dyn FnOnce() + Send>,
    ) -> BoxFuture<'static, Result<(), ConnectorError>> {
        Box::pin(async { Err(ConnectorError::unsupported("blocking work outside a task")) })
    }

    fn add_metric(&self, _: &str, _: u64) {}

    fn reserve(&self, _: usize) -> Result<Lease, ConnectorError> {
        Err(ConnectorError::unsupported("query memory outside a task"))
    }
}

/// The options as text to check, before a query starts. A secret reference has no value yet: a
/// `kafka.*` one stands as a fixed text, which no check here reads.
fn checkable_options(
    options: &BTreeMap<String, OptionValue>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    let (references, values): (BTreeMap<_, _>, BTreeMap<_, _>) = options
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .partition(|(_, v)| matches!(v, OptionValue::Secret(SecretValue::Reference { .. })));
    let mut text = exposed_options(FORMAT, &values)?;
    for key in references.into_keys() {
        if client_option(&key).is_none() {
            return Err(invalid(&format!(
                "option `{key}`: only a kafka.* option takes a secret reference"
            )));
        }
        text.insert(key, UNRESOLVED.to_owned());
    }
    Ok(text)
}

/// The option's name when it makes the client read a local file.
fn names_local_file<'a>(option: &'a str, value: &OptionValue) -> Option<&'a str> {
    let name = client_option(option)?.to_ascii_lowercase();
    let by_name = ["location", "file", "keytab"]
        .iter()
        .any(|last| name.rsplit('.').next() == Some(*last));
    // A JAAS entry can name a key tab. A reference has no value to look at:
    // `exposed_options` refuses it.
    let by_value = name == "sasl.jaas.config"
        && match value {
            OptionValue::Plain(s) => names_key_tab(s),
            OptionValue::Secret(SecretValue::Inline(s)) => names_key_tab(s.expose_secret()),
            OptionValue::Url(u) => names_key_tab(u.expose_secret().expose_secret()),
            OptionValue::Secret(SecretValue::Reference { .. }) => false,
        };
    (by_name || by_value).then_some(option)
}

fn names_key_tab(jaas: &str) -> bool {
    jaas.to_ascii_lowercase().contains("keytab")
}

/// Spark's `ConsumerStrategy.toString`: the topics in the option's own order.
fn strategy_text(strategy: &Strategy, options: &BTreeMap<String, String>) -> String {
    match strategy {
        Strategy::Assign(partitions) => {
            let partitions: Vec<String> = partitions
                .iter()
                .map(|(topic, partition)| format!("{topic}-{partition}"))
                .collect();
            format!("Assign[{}]", partitions.join(", "))
        }
        Strategy::Subscribe(_) => {
            let topics: Vec<&str> = options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("subscribe"))
                .map(|(_, v)| v.split(',').map(str::trim).filter(|t| !t.is_empty()))
                .into_iter()
                .flatten()
                .collect();
            format!("Subscribe[{}]", topics.join(", "))
        }
        Strategy::Pattern(_) => {
            let pattern = options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("subscribePattern"))
                .map_or("", |(_, v)| v.trim());
            format!("SubscribePattern[{pattern}]")
        }
    }
}

fn invalid(message: &str) -> KrishivError {
    KrishivConnectorInvalidOption {
        connector: FORMAT.to_owned(),
        message: message.to_owned(),
    }
    .into()
}

fn unavailable(reason: &str) -> KrishivError {
    KrishivConnectorUnavailable {
        connector: FORMAT.to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
