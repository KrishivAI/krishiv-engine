// SPDX-License-Identifier: Apache-2.0
//! The options of the Kafka sink: Spark's `topic` and `kafka.*`, and Krishiv's own `krishiv.*` ones for
//! the exactly-once writes.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use krafka::Properties;
use krishiv_connector_sdk::StreamContext;

use crate::error::Result;
use crate::options::{Hidden, client_option, hide, invalid, invalid_redacted, number};

/// The transactions' timeout when `kafka.transaction.timeout.ms` is not set: 15 minutes, the
/// default of a broker's `transaction.max.timeout.ms`.
const DEFAULT_TRANSACTION_TIMEOUT: Duration = Duration::from_mins(15);

/// How long the reading of the progress marks waits for open transactions: a little longer than
/// the default transaction timeout, after which the broker ends them.
const DEFAULT_PROGRESS_READ_TIMEOUT: Duration = Duration::from_mins(16);

/// The client option that sets the transactions' timeout.
pub(crate) const TRANSACTION_TIMEOUT: &str = "kafka.transaction.timeout.ms";
/// The sink option that names the progress topic.
pub(crate) const PROGRESS_TOPIC: &str = "krishiv.progressTopic";
const PROGRESS_REPLICATION: &str = "krishiv.progressTopic.replicationFactor";
const PROGRESS_MIN_ISR: &str = "krishiv.progressTopic.minInsyncReplicas";
/// The sink option that bounds the wait for open transactions at a start.
pub(crate) const PROGRESS_READ_TIMEOUT: &str = "krishiv.progressReadTimeoutMs";

/// Why rows and progress marks never share a topic.
pub(crate) const SAME_TOPIC: &str = "the rows and the progress marks need two topics: a row in the \
     progress topic reads as a damaged mark, and the query could not start again";

/// The client options that change which partition a record goes to.
const PARTITIONING: [&str; 2] = ["partitioner.rack.aware", "partitioner.ignore.keys"];

/// The parsed options of one Kafka sink.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    /// `topic`: every row's topic; without it the `topic` column names it.
    pub topic: Option<String>,
    /// `kafka.acks` is 0: nothing says whether a record was stored. Never so exactly once.
    pub unacknowledged: bool,
    /// `kafka.*` without the prefix, and without the transactions' timeout.
    pub client: Properties,
    /// The timeout of the transactions.
    pub transaction_timeout: Duration,
    /// The progress topic, when it is not the query's own.
    pub progress_topic: Option<String>,
    /// The replication factor of a progress topic this sink creates.
    pub progress_replication: i16,
    /// `min.insync.replicas` of a progress topic this sink creates.
    pub progress_min_isr: i16,
    /// How long the reading of the marks waits for open transactions.
    pub progress_read_timeout: Duration,
    /// The option texts errors never show.
    pub hidden: Hidden,
    /// The options that change the partition a record goes to, for the query's fingerprint.
    pub partitioning: BTreeMap<String, String>,
}

impl SinkOptions {
    /// Parses `options`, whose names are case-insensitive as in Spark.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` with Spark's message where Spark has one.
    pub(crate) fn parse(
        options: &BTreeMap<String, String>,
        exactly_once: bool,
        context: &StreamContext,
    ) -> Result<Self> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        check_client(&get, exactly_once)?;
        let replication = positive(&get, PROGRESS_REPLICATION)?.unwrap_or(3);
        let min_isr = positive(&get, PROGRESS_MIN_ISR)?.unwrap_or_else(|| 2.min(replication));
        if min_isr > replication {
            return Err(invalid(
                PROGRESS_MIN_ISR,
                &min_isr.to_string(),
                &format!("it is above {PROGRESS_REPLICATION} ({replication})"),
            ));
        }
        let topic = get("topic").map(|t| t.trim().to_owned());
        let progress_topic = get(PROGRESS_TOPIC).map(|t| t.trim().to_owned());
        if exactly_once
            && let Some(name) = progress_topic
                .as_ref()
                .filter(|p| topic.as_ref() == Some(*p))
        {
            return Err(invalid(PROGRESS_TOPIC, name, SAME_TOPIC));
        }
        let (mut hidden, mut client) = (BTreeSet::new(), Properties::new());
        let mut partitioning = BTreeMap::new();
        for (key, value) in options {
            let Some(name) = client_option(key).map(str::to_ascii_lowercase) else {
                continue;
            };
            hide(&name, value, &mut hidden);
            if PARTITIONING.contains(&name.as_str()) {
                partitioning.insert(name.clone(), value.clone());
            }
            if name != "transaction.timeout.ms" {
                client.insert(name, value.as_str());
            }
        }
        Ok(Self {
            topic,
            unacknowledged: get("kafka.acks").is_some_and(|v| v.trim() == "0"),
            client,
            transaction_timeout: millis(&get, TRANSACTION_TIMEOUT)?
                .unwrap_or(DEFAULT_TRANSACTION_TIMEOUT),
            progress_topic,
            progress_replication: replication,
            progress_min_isr: min_isr,
            progress_read_timeout: millis(&get, PROGRESS_READ_TIMEOUT)?
                .unwrap_or(DEFAULT_PROGRESS_READ_TIMEOUT),
            hidden: Hidden::new(hidden, context.clone()),
            partitioning,
        })
    }
}

/// Refuses the client options that the sink sets itself or that break its guarantee.
fn check_client<'a>(get: &impl Fn(&str) -> Option<&'a str>, exactly_once: bool) -> Result<()> {
    if get("kafka.bootstrap.servers").is_none() {
        return Err(invalid(
            "kafka.bootstrap.servers",
            "",
            "Option 'kafka.bootstrap.servers' must be specified for configuring Kafka producer",
        ));
    }
    // Spark's texts, its grammar included.
    for (option, text) in [
        (
            "kafka.key.serializer",
            "Kafka option 'key.serializer' is not supported as keys are serialized with ByteArraySerializer.",
        ),
        (
            "kafka.value.serializer",
            "Kafka option 'value.serializer' is not supported as value are serialized with ByteArraySerializer.",
        ),
    ] {
        if get(option).is_some() {
            return Err(invalid_redacted(option, text));
        }
    }
    if get("kafka.transactional.id").is_some() {
        return Err(invalid_redacted(
            "kafka.transactional.id",
            "the sink sets the transactional ids itself: one per query, sink and task",
        ));
    }
    if !exactly_once {
        return Ok(());
    }
    if get("kafka.enable.idempotence").is_some_and(|v| v.trim().eq_ignore_ascii_case("false")) {
        return Err(invalid_redacted(
            "kafka.enable.idempotence",
            "exactly-once writes need an idempotent producer",
        ));
    }
    if get("kafka.acks").is_some_and(|v| !matches!(v.trim(), "all" | "-1")) {
        return Err(invalid_redacted(
            "kafka.acks",
            "exactly-once writes need `all`",
        ));
    }
    Ok(())
}

/// A count of at least one that fits Kafka's 16 bits.
fn positive<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str) -> Result<Option<i16>> {
    number(get, name)?
        .map(|n| {
            i16::try_from(n)
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid(name, &n.to_string(), "it must be from 1 to 32767"))
        })
        .transpose()
}

/// A time in milliseconds, at least one.
fn millis<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str) -> Result<Option<Duration>> {
    match number(get, name)? {
        Some(0) => Err(invalid(name, "0", "it must be above 0")),
        // Kafka's timeouts are 32-bit.
        Some(ms) if i32::try_from(ms).is_err() => Err(invalid(
            name,
            &ms.to_string(),
            "it must be at most 2147483647",
        )),
        ms => Ok(ms.map(Duration::from_millis)),
    }
}

#[cfg(test)]
mod tests;
