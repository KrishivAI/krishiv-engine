// SPDX-License-Identifier: Apache-2.0
//! `readStream.format("kafka")` and `writeStream.format("kafka")`: the [`StreamSourceFactory`] and
//! [`StreamSinkFactory`] a binary registers on its engine runtime (feature `session`).
//!
//! They refuse what the runtime's operator has not allowed. krafka dials brokers itself, past the
//! engine's egress policy, so no Kafka source or sink is built while that policy is enforced; and a server
//! refuses the client options that name files on its own disk.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    KrishivConnectorInvalidOption, KrishivConnectorUnavailable, KrishivError,
};
use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::stream_sinks::StreamSinkFactory;
use krishiv_session::stream_sources::{
    BuiltStreamSource, StreamSourceDeps, StreamSourceFactory, exposed_options,
};
use krishiv_stream::StreamSink;
use krishiv_types::StructType;
use krishiv_types::stream::{SinkId, SourceId};

use crate::options::{FORMAT, KafkaOptions, Strategy, client_option};
use crate::source::kafka_columns;
use crate::{KafkaSink, KafkaSource};

/// Spark's `require` in `KafkaSourceProvider.sourceSchema`, with the prefix Scala puts before it.
const FIXED_SCHEMA: &str =
    "requirement failed: Kafka source has a fixed schema and cannot be set with a custom one";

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
        let mut options = checkable_options(options)?;
        if user_schema.is_some() {
            // Spark checks the options, then the schema, then `includeHeaders`.
            options.retain(|k, _| !k.eq_ignore_ascii_case("includeHeaders"));
            KafkaOptions::parse(&options)?;
            return Err(invalid(FIXED_SCHEMA));
        }
        Ok(kafka_columns(
            KafkaOptions::parse(&options)?.include_headers,
        ))
    }

    fn build(
        &self,
        id: SourceId,
        options: &BTreeMap<String, OptionValue>,
        deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        let options = allowed(options, deps)?;
        let parsed = KafkaOptions::parse(&options)?;
        let description = format!("KafkaV2[{}]", strategy_text(&parsed.strategy, &options));
        let built =
            BuiltStreamSource::new(Arc::new(KafkaSource::try_new(id, &options)?), description);
        Ok(match parsed.max_offsets_per_trigger {
            Some(max) => built.with_read_limit(format!("MaxRows: {max}")),
            None => built,
        })
    }
}

/// Builds the sinks of `writeStream.format("kafka")`.
#[derive(Debug, Clone, Copy, Default)]
pub struct KafkaSinkFactory;

impl StreamSinkFactory for KafkaSinkFactory {
    fn name(&self) -> &str {
        FORMAT
    }

    fn description(&self) -> &str {
        "KafkaTable"
    }

    fn check(
        &self,
        options: &BTreeMap<String, OptionValue>,
        schema: &StructType,
    ) -> Result<(), KrishivError> {
        let options = checkable_options(options)?;
        KafkaSink::try_new(SinkId::default_single(), &options, schema, false)?;
        Ok(())
    }

    fn build(
        &self,
        id: SinkId,
        options: &BTreeMap<String, OptionValue>,
        schema: &StructType,
        exactly_once: bool,
        deps: &StreamSourceDeps,
    ) -> Result<Arc<dyn StreamSink>, KrishivError> {
        let options = allowed(options, deps)?;
        let sink = KafkaSink::try_new(id, &options, schema, exactly_once)?;
        Ok(Arc::new(sink))
    }
}

/// The options with their secrets, once the runtime's operator allows this client and what they name.
fn allowed(
    options: &BTreeMap<String, OptionValue>,
    deps: &StreamSourceDeps,
) -> Result<BTreeMap<String, String>, KrishivError> {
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
    exposed_options(FORMAT, options)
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
        text.insert(key, "secret".to_owned());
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
