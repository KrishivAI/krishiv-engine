// SPDX-License-Identifier: Apache-2.0
//! `readStream.format("kafka")` and `writeStream.format("kafka")`: the [`StreamSourceFactory`] and
//! [`StreamSinkFactory`] a binary registers on its engine runtime (feature `session`).
//!
//! They keep to what the runtime's operator allows. Under an enforced egress policy every connection
//! goes through the policy's address rule ([`AddressRule`]), for the brokers in the options and for the
//! ones the cluster advertises; the HTTP proxy of `krishiv.io.egress.proxy` carries no Kafka, so both
//! are refused when one is set. A server refuses the client options that name files on its own
//! disk, and the sign-in that would take its own AWS credentials.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    KrishivConnectorInvalidOption, KrishivConnectorUnavailable, KrishivError,
};
use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_connector_sdk as sdk;
use krishiv_connector_sdk::{BoxFuture, ConnectorError, ContextHost, Lease, StreamContext};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::stream_sinks::StreamSinkFactory;
use krishiv_session::stream_sources::{
    BuiltStreamSource, StreamSourceDeps, StreamSourceFactory, exposed_options,
};
use krishiv_stream::StreamSink;
use krishiv_stream::connector::{ConnectorSource, stream_context};
use krishiv_types::stream::{SinkId, SourceId};
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use crate::options::{FORMAT, KafkaOptions, Strategy, client_option};
use crate::{AddressRule, KafkaSink, KafkaSource};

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
        allowed(options, deps)?;
        let given = options;
        let options = exposed_options(FORMAT, given)?;
        let parsed = parse(given, &options)?;
        let description = format!("KafkaV2[{}]", strategy_text(&parsed.strategy, &options));
        let secrets = as_secrets(given, &options);
        let source = KafkaSource::try_new(&options, &context())
            .map_err(|e| krishiv_exec::connector::krishiv_error(FORMAT, &secrets, &e))?;
        let source = match address_rule(deps) {
            Some(rule) => source.with_address_rule(rule),
            None => source,
        };
        let source = ConnectorSource::new(id, FORMAT, secrets, Arc::new(source));
        let built = BuiltStreamSource::new(Arc::new(source), description);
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
        allowed(options, deps)?;
        let options = exposed_options(FORMAT, options)?;
        let addresses = address_rule(deps);
        let sink = KafkaSink::with_addresses(id, &options, schema, exactly_once, addresses)?;
        Ok(Arc::new(sink))
    }
}

/// Refuses options this process must not act on.
fn allowed(
    options: &BTreeMap<String, OptionValue>,
    deps: &StreamSourceDeps,
) -> Result<(), KrishivError> {
    if deps.proxy.is_some() {
        return Err(unavailable(
            "its connections cannot go through the HTTP proxy krishiv.io.egress.proxy names.",
        ));
    }
    if deps.mode != DeclMode::Server {
        return Ok(());
    }
    if let Some(option) = options.iter().find_map(|(k, v)| names_local_file(k, v)) {
        return Err(unavailable(&format!(
            "the option {option} names a file on the server."
        )));
    }
    if let Some(option) = options.iter().find_map(|(k, v)| signs_in_as_host(k, v)) {
        return Err(unavailable(&format!(
            "the option {option} would use the server's own AWS credentials."
        )));
    }
    Ok(())
}

/// The egress policy as the client's address rule, when it is enforced. No host is exempt: only
/// `krishiv.io.egress.allowedCidrs` opens a private address.
fn address_rule(deps: &StreamSourceDeps) -> Option<AddressRule> {
    let scope = deps
        .egress
        .enforced()
        .then(|| deps.egress.scope::<_, &str>([]))?;
    Some(AddressRule::new(move |host, resolved| match host {
        None => resolved
            .iter()
            .copied()
            .filter(|ip| scope.permits(None, *ip))
            .collect(),
        // The policy lets a cloud provider's own names reach its metadata addresses, for the engine's
        // credential providers. No broker has such a name, and `check_redirect` refuses them.
        Some(host) if scope.check_redirect(host).is_err() => Vec::new(),
        Some(host) => scope.filter(host, resolved).unwrap_or_default(),
    }))
}

/// The columns `load()` shows: the engine's types of the source's own Arrow schema.
fn kafka_columns(include_headers: bool) -> StructType {
    let columns = [
        ("key", DataType::Binary),
        ("value", DataType::Binary),
        ("topic", DataType::String),
        ("partition", DataType::Integer),
        ("offset", DataType::Long),
        ("timestamp", DataType::Timestamp),
        ("timestampType", DataType::Integer),
    ];
    let headers = include_headers.then(|| ("headers", headers_type()));
    StructType::new(
        columns
            .into_iter()
            .chain(headers)
            .map(|(name, data_type)| StructField::new(name, data_type, true)),
    )
}

/// The type of the `headers` column, of the source and of the sink.
pub(crate) fn headers_type() -> DataType {
    let header = StructType::new([
        StructField::new("key", DataType::String, true),
        StructField::new("value", DataType::Binary, true),
    ]);
    DataType::Array(Arc::new(ArrayType::new(DataType::Struct(header), true)))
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

/// The engine's services for a source or sink built outside a task: Java patterns, time strings and
/// redaction, which are all they use.
pub(crate) fn context() -> StreamContext {
    stream_context(Arc::new(NoTask))
}

/// The host of a source or sink that no task runs yet.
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
    let name = client_option(option)?.trim().to_ascii_lowercase();
    let by_name = ["location", "file", "keytab"]
        .iter()
        .any(|last| name.rsplit('.').next() == Some(*last));
    // A JAAS entry can name a key tab. A reference has no value to look at:
    // `exposed_options` refuses it.
    let by_value = name == "sasl.jaas.config" && value_is(value, names_key_tab);
    (by_name || by_value).then_some(option)
}

/// The option's name when it makes the client sign in with the AWS credentials of this process's
/// environment: krafka takes them from nowhere else for `AWS_MSK_IAM`.
fn signs_in_as_host<'a>(option: &'a str, value: &OptionValue) -> Option<&'a str> {
    let name = client_option(option)?.trim().to_ascii_lowercase();
    let msk_iam = |v: &str| v.to_ascii_uppercase().contains("AWS_MSK_IAM");
    (matches!(name.as_str(), "sasl.mechanism" | "sasl.mechanisms") && value_is(value, msk_iam))
        .then_some(option)
}

/// Whether the text of `value` passes `check`. A reference has no text yet.
fn value_is(value: &OptionValue, check: impl Fn(&str) -> bool) -> bool {
    match value {
        OptionValue::Plain(s) => check(s),
        OptionValue::Secret(SecretValue::Inline(s)) => check(s.expose_secret()),
        OptionValue::Url(u) => check(u.expose_secret().expose_secret()),
        OptionValue::Secret(SecretValue::Reference { .. }) => false,
    }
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
