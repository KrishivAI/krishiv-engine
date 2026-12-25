// SPDX-License-Identifier: Apache-2.0
//! The Kafka source's options, checked in the order Spark 4.2.0 checks them (`KafkaSourceProvider`:
//! `includeHeaders` when the table is built, then `validateStreamOptions`, `validateGeneralOptions`,
//! the starting offsets, the strategy's JSON and `failOnDataLoss`).
//!
//! Spark raises most of these as a Java `IllegalArgumentException` with no error class; Krishiv raises
//! `KRISHIV_INVALID_FORMAT_OPTION_VALUE` with Spark's message as the reason. The value of a
//! `kafka.*` option is never shown: it may be a credential.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{
    KrishivError, KrishivInvalidFormatOptionValue, KrishivKafkaClientError,
    KrishivUnsupportedFeature, LegacyErrorTemp3206,
};
use krishiv_common::secret::REDACTED;
use krishiv_exec::Result;
use serde_json::Value;

/// The data source name in error messages.
pub(crate) const FORMAT: &str = "kafka";

/// How the source picks its partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Strategy {
    /// `assign`: these partitions, sorted, without repeats.
    Assign(Vec<(String, i32)>),
    /// `subscribe`: every partition of these topics, sorted, without repeats.
    Subscribe(Vec<String>),
}

/// Where a new query starts reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StartingOffsets {
    /// The earliest offset of each partition.
    Earliest,
    /// The latest offset of each partition (Spark's default for a stream).
    Latest,
    /// An offset per partition: `-2` earliest, `-1` latest.
    Specific(BTreeMap<(String, i32), i64>),
}

/// Spark's `-2` in specific starting offsets.
pub(crate) const EARLIEST: i64 = -2;
/// Spark's `-1` in specific starting offsets.
pub(crate) const LATEST: i64 = -1;

/// The checked options of one Kafka source.
#[derive(Debug)]
pub(crate) struct KafkaOptions {
    pub(crate) strategy: Strategy,
    pub(crate) starting: StartingOffsets,
    pub(crate) fail_on_data_loss: bool,
    pub(crate) max_offsets_per_trigger: Option<i64>,
    pub(crate) max_records_per_partition: Option<i64>,
    pub(crate) include_headers: bool,
    /// `kafka.group.id`: offsets are committed to this group, best effort.
    pub(crate) group_id: Option<String>,
    /// `kafka.isolation.level` is `read_committed`.
    pub(crate) read_committed: bool,
    /// `fetchOffset.numRetries`: how often Spark tries to describe the topics and list offsets.
    pub(crate) offset_attempts: u32,
    /// `fetchOffset.retryIntervalMs`: the wait between those attempts.
    pub(crate) offset_retry_interval: Duration,
    /// `kafkaConsumer.pollTimeoutMs`: how long a read may stay at one offset before it fails.
    pub(crate) poll_timeout: Duration,
    /// The `kafka.*` options without their prefix, for the client.
    pub(crate) client: krafka::Properties,
    /// The values of the `kafka.*` options, for the errors that quote the client.
    pub(crate) hidden: Hidden,
}

const AUTO_OFFSET_RESET: &str = "\nKafka option 'auto.offset.reset' is not supported.\n\
Instead set the source option 'startingoffsets' to 'earliest' or 'latest'\n\
to specify where to start. Structured Streaming manages which offsets are consumed\n\
internally, rather than relying on the kafkaConsumer to do it. This will ensure that no\n\
data is missed when new topics/partitions are dynamically subscribed. Note that\n\
'startingoffsets' only applies when a new Streaming query is started, and\n\
that resuming will always pick up from where the query left off. See the docs for more\n\
details.\n         ";

const STRATEGY_KEYS: &str = "subscribe, subscribepattern, assign";

impl KafkaOptions {
    /// Checks a stream reader's options.
    ///
    /// # Errors
    /// `_LEGACY_ERROR_TEMP_3206` for an `includeHeaders` that is not a boolean;
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` with Spark's message for every option Spark refuses;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for an option Spark takes that Krishiv does not yet;
    /// `KRISHIV_KAFKA_CLIENT_ERROR` when the client refuses a `kafka.*` option.
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        let include_headers = match get("includeHeaders") {
            None => false,
            Some(v) if v.eq_ignore_ascii_case("true") => true,
            Some(v) if v.eq_ignore_ascii_case("false") => false,
            Some(v) => {
                return Err(LegacyErrorTemp3206 {
                    value: v.to_owned(),
                }
                .into());
            }
        };
        if let Some(v) = get("endingOffsets") {
            return Err(invalid(
                "endingOffsets",
                v,
                "ending offset not valid in streaming queries",
            ));
        }
        if let Some(v) = get("endingOffsetsByTimestamp") {
            return Err(invalid(
                "endingOffsetsByTimestamp",
                v,
                "ending timestamp not valid in streaming queries",
            ));
        }
        let strategy_text = check_strategy(&get)?;
        let max_records_per_partition = check_general(&get)?;
        let (min_trigger, max_trigger) = trigger_bounds(&get)?;
        let starting = starting_offsets(&get)?;
        let strategy = match strategy_text {
            StrategyText::Assign(text) => Strategy::Assign(assign_partitions(text)?),
            StrategyText::Subscribe(topics) => Strategy::Subscribe(topics),
            StrategyText::Pattern => return Err(unsupported("the Kafka option subscribePattern")),
        };
        let fail_on_data_loss = match get("failOnDataLoss") {
            None => true,
            Some(v) if v.eq_ignore_ascii_case("true") => true,
            Some(v) if v.eq_ignore_ascii_case("false") => false,
            Some(v) => {
                return Err(invalid(
                    "failOnDataLoss",
                    v,
                    &format!("For input string: \"{v}\""),
                ));
            }
        };
        if min_trigger.is_some() {
            return Err(unsupported("the Kafka option minOffsetsPerTrigger"));
        }
        if get("maxTriggerDelay").is_some() {
            return Err(unsupported("the Kafka option maxTriggerDelay"));
        }
        if let Some(max) = max_trigger
            && max < 1
        {
            return Err(unsupported("a Kafka maxOffsetsPerTrigger smaller than 1"));
        }
        let offset_attempts = number(&get, "fetchOffset.numRetries")?.unwrap_or(3);
        let offset_retry_interval = number(&get, "fetchOffset.retryIntervalMs")?.unwrap_or(1000);
        let poll_timeout = number(&get, "kafkaConsumer.pollTimeoutMs")?.unwrap_or(120_000);
        let mut client = krafka::Properties::new();
        let mut group_id = None;
        let mut read_committed = false;
        let mut hidden = BTreeSet::new();
        for (key, value) in options {
            // Spark reads the options from a case-insensitive map, whose keys are lower case.
            if let Some(name) = client_option(key).map(str::to_ascii_lowercase) {
                if name == "group.id" {
                    group_id = Some(value.clone());
                }
                if name == "isolation.level" {
                    read_committed = value.trim().eq_ignore_ascii_case("read_committed");
                }
                hide(&name, value, &mut hidden);
                client.insert(name, value.as_str());
            }
        }
        Ok(Self {
            strategy,
            starting,
            fail_on_data_loss,
            max_offsets_per_trigger: max_trigger,
            max_records_per_partition,
            include_headers,
            group_id,
            read_committed,
            offset_attempts: u32::try_from(offset_attempts).unwrap_or(u32::MAX).max(1),
            offset_retry_interval: Duration::from_millis(offset_retry_interval),
            poll_timeout: Duration::from_millis(poll_timeout),
            client,
            hidden: Hidden::new(hidden),
        })
    }
}

/// An option that holds a count or milliseconds, never negative.
fn number<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str) -> Result<Option<u64>> {
    get(name)
        .map(|v| {
            v.parse()
                .map_err(|_| invalid(name, v, &format!("For input string: \"{v}\"")))
        })
        .transpose()
}

enum StrategyText<'a> {
    Assign(&'a str),
    Subscribe(Vec<String>),
    Pattern,
}

fn check_strategy<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<StrategyText<'a>> {
    let present: Vec<(&str, &str)> = ["assign", "subscribe", "subscribePattern"]
        .into_iter()
        .filter_map(|k| get(k).map(|v| (k, v)))
        .collect();
    let [(key, value)] = present.as_slice() else {
        let reason = if present.is_empty() {
            format!(
                "One of the following options must be specified for Kafka source: {STRATEGY_KEYS}. \
                 See the docs for more details."
            )
        } else {
            format!(
                "Only one of the following options can be specified for Kafka source: {STRATEGY_KEYS}. \
                 See the docs for more details."
            )
        };
        return Err(invalid("assign, subscribe, subscribepattern", "", &reason));
    };
    match *key {
        "assign" => {
            if value.trim().starts_with('{') {
                Ok(StrategyText::Assign(value))
            } else {
                Err(invalid(
                    key,
                    value,
                    &format!(
                        "No topicpartitions to assign as specified value for option 'assign' is '{value}'"
                    ),
                ))
            }
        }
        "subscribe" => {
            let topics: BTreeSet<String> = value
                .split(',')
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(str::to_owned)
                .collect();
            if topics.is_empty() {
                Err(invalid(
                    key,
                    value,
                    &format!(
                        "No topics to subscribe to as specified value for option 'subscribe' is '{value}'"
                    ),
                ))
            } else {
                Ok(StrategyText::Subscribe(topics.into_iter().collect()))
            }
        }
        _ => {
            if value.trim().is_empty() {
                Err(invalid(
                    key,
                    value,
                    &format!(
                        "Pattern to subscribe is empty as specified value for option 'subscribePattern' is '{value}'"
                    ),
                ))
            } else {
                Ok(StrategyText::Pattern)
            }
        }
    }
}

/// `minPartitions`, `maxRecordsPerPartition` and the unsupported `kafka.*` keys, in Spark's order;
/// returns `maxRecordsPerPartition`.
fn check_general<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Option<i64>> {
    if let Some(v) = get("minPartitions") {
        let n: i32 = v
            .parse()
            .map_err(|_| invalid("minPartitions", v, &format!("For input string: \"{v}\"")))?;
        if n <= 0 {
            return Err(invalid(
                "minPartitions",
                v,
                "minPartitions must be positive",
            ));
        }
        tracing::warn!(
            "The Kafka option minPartitions is ignored: a topic partition is one split. Use \
             maxRecordsPerPartition to read it in smaller pieces."
        );
    }
    let max_records = match get("maxRecordsPerPartition") {
        None => None,
        Some(v) => {
            let n: i64 = v.parse().map_err(|_| {
                invalid(
                    "maxRecordsPerPartition",
                    v,
                    &format!("For input string: \"{v}\""),
                )
            })?;
            if n <= 0 {
                return Err(invalid(
                    "maxRecordsPerPartition",
                    v,
                    "maxrecordsperpartition must be positive",
                ));
            }
            Some(n)
        }
    };
    if get("kafka.auto.offset.reset").is_some() {
        return Err(invalid_redacted(
            "kafka.auto.offset.reset",
            AUTO_OFFSET_RESET,
        ));
    }
    if get("kafka.key.deserializer").is_some() {
        return Err(invalid_redacted(
            "kafka.key.deserializer",
            "Kafka option 'key.deserializer' is not supported as keys are deserialized as byte \
             arrays with ByteArrayDeserializer. Use DataFrame operations to explicitly deserialize \
             the keys.",
        ));
    }
    if get("kafka.value.deserializer").is_some() {
        return Err(invalid_redacted(
            "kafka.value.deserializer",
            "Kafka option 'value.deserializer' is not supported as values are deserialized as \
             byte arrays with ByteArrayDeserializer. Use DataFrame operations to explicitly \
             deserialize the values.",
        ));
    }
    for name in ["enable.auto.commit", "interceptor.classes"] {
        let key = format!("kafka.{name}");
        if get(&key).is_some() {
            return Err(invalid_redacted(
                &key,
                &format!("Kafka option '{name}' is not supported"),
            ));
        }
    }
    if get("kafka.bootstrap.servers").is_none() {
        return Err(invalid(
            "kafka.bootstrap.servers",
            "",
            "Option 'kafka.bootstrap.servers' must be specified for configuring Kafka consumer",
        ));
    }
    Ok(max_records)
}

/// `minOffsetsPerTrigger` and `maxOffsetsPerTrigger`. Spark compares them only when both are set,
/// and parses each only then or when the stream reads it.
fn trigger_bounds<'a>(
    get: &impl Fn(&str) -> Option<&'a str>,
) -> Result<(Option<i64>, Option<i64>)> {
    let parse = |name: &str| -> Result<Option<i64>> {
        get(name)
            .map(|v| {
                v.parse::<i64>()
                    .map_err(|_| invalid(name, v, &format!("For input string: \"{v}\"")))
            })
            .transpose()
    };
    let min = parse("minOffsetsPerTrigger")?;
    let max = parse("maxOffsetsPerTrigger")?;
    if let (Some(min), Some(max)) = (min, max)
        && min > max
    {
        return Err(invalid(
            "minOffsetsPerTrigger",
            &min.to_string(),
            &format!(
                "The value of minOffsetPerTrigger({min}) is higher than the maxOffsetsPerTrigger({max})."
            ),
        ));
    }
    Ok((min, max))
}

fn starting_offsets<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<StartingOffsets> {
    if let Some(v) = get("startingOffsetsByTimestampStrategy")
        && !v.eq_ignore_ascii_case("error")
        && !v.eq_ignore_ascii_case("latest")
    {
        return Err(invalid(
            "startingOffsetsByTimestampStrategy",
            v,
            &format!("No value found for '{}'", v.to_uppercase()),
        ));
    }
    if get("startingTimestamp").is_some() {
        return Err(unsupported("the Kafka option startingTimestamp"));
    }
    if get("startingOffsetsByTimestamp").is_some() {
        return Err(unsupported("the Kafka option startingOffsetsByTimestamp"));
    }
    let Some(text) = get("startingOffsets") else {
        return Ok(StartingOffsets::Latest);
    };
    let trimmed = text.trim();
    if trimmed.eq_ignore_ascii_case("latest") {
        return Ok(StartingOffsets::Latest);
    }
    if trimmed.eq_ignore_ascii_case("earliest") {
        return Ok(StartingOffsets::Earliest);
    }
    let fail = || {
        invalid(
            "startingOffsets",
            text,
            &format!(
                r#"Expected e.g. {{"topicA":{{"0":23,"1":-1}},"topicB":{{"0":-2}}}}, got {trimmed}"#
            ),
        )
    };
    let Ok(Value::Object(topics)) = serde_json::from_str::<Value>(trimmed) else {
        return Err(fail());
    };
    let mut offsets = BTreeMap::new();
    for (topic, parts) in topics {
        let Value::Object(parts) = parts else {
            return Err(fail());
        };
        for (part, offset) in parts {
            let part: i32 = part.parse().map_err(|_| fail())?;
            let offset = offset.as_i64().ok_or_else(fail)?;
            offsets.insert((topic.clone(), part), offset);
        }
    }
    Ok(StartingOffsets::Specific(offsets))
}

fn assign_partitions(text: &str) -> Result<Vec<(String, i32)>> {
    let fail = || {
        invalid(
            "assign",
            text,
            &format!(
                r#"Expected e.g. {{"topicA":[0,1],"topicB":[0,1]}}, got {}"#,
                text.trim()
            ),
        )
    };
    let Ok(Value::Object(topics)) = serde_json::from_str::<Value>(text.trim()) else {
        return Err(fail());
    };
    let mut partitions = BTreeSet::new();
    for (topic, parts) in topics {
        let Value::Array(parts) = parts else {
            return Err(fail());
        };
        for part in parts {
            let part = part
                .as_i64()
                .and_then(|p| i32::try_from(p).ok())
                .ok_or_else(fail)?;
            partitions.insert((topic.clone(), part));
        }
    }
    Ok(partitions.into_iter().collect())
}

/// The client's name of a `kafka.*` option; `None` for every other option.
pub(crate) fn client_option(option: &str) -> Option<&str> {
    let (prefix, name) = (option.get(..6)?, option.get(6..)?);
    (prefix.eq_ignore_ascii_case("kafka.") && !name.is_empty()).then_some(name)
}

/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` with Spark's message as the reason.
pub(crate) fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    let value = if client_option(option).is_some() {
        REDACTED
    } else {
        value
    };
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: format!("\"{FORMAT}\""),
        reason: reason.to_owned(),
    }
    .into()
}

fn invalid_redacted(option: &str, reason: &str) -> KrishivError {
    invalid(option, REDACTED, reason)
}

/// `KRISHIV_UNSUPPORTED_FEATURE`.
pub(crate) fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// Adds the texts of the client option `name` that an error may not show: its value, and for the
/// bootstrap servers each address and each host, because the client names them one by one.
fn hide(name: &str, value: &str, hidden: &mut BTreeSet<String>) {
    let mut add = |text: &str| {
        let text = text.trim();
        // Counts, times and switches say nothing, and hiding a `1` would spoil every message.
        let plain = text.parse::<bool>().is_ok()
            || (text.len() < 4 && text.bytes().all(|b| b.is_ascii_digit()));
        if !plain {
            hidden.insert(text.to_owned());
        }
    };
    add(value);
    if name == "bootstrap.servers" {
        for server in value.split(',') {
            add(server);
            if let Some((host, _)) = server.rsplit_once(':') {
                add(host);
            }
        }
    }
}

/// The texts of the `kafka.*` options that no error may show.
#[derive(Clone)]
pub(crate) struct Hidden(Arc<[String]>);

impl std::fmt::Debug for Hidden {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Hidden({} values)", self.0.len())
    }
}

impl Hidden {
    fn new(texts: BTreeSet<String>) -> Self {
        let mut texts: Vec<String> = texts.into_iter().collect();
        // Longest first: an address is replaced whole, not only its host.
        texts.sort_by_key(|t| std::cmp::Reverse(t.len()));
        Self(texts.into())
    }

    /// `KRISHIV_KAFKA_CLIENT_ERROR`, with the option values and other secrets left out of `reason`.
    pub(crate) fn client_error(
        &self,
        operation: &str,
        reason: &impl std::fmt::Display,
    ) -> KrishivError {
        let reason = self
            .0
            .iter()
            .fold(reason.to_string(), |text, value| replace_text(&text, value));
        KrishivKafkaClientError {
            operation: operation.to_owned(),
            reason: krishiv_common::redact::redact(&reason).into_owned(),
        }
        .into()
    }
}

/// `text` with `value` replaced by [`REDACTED`]. A value shorter than 8 bytes is replaced only where it
/// stands alone, so that the group `t` does not hide a part of the topic partition `t-0`.
fn replace_text(text: &str, value: &str) -> String {
    let part = |c: char| c.is_alphanumeric() || c == '-' || c == '_';
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    for (at, _) in text.match_indices(value) {
        let (before, after) = (&text[..at], &text[at + value.len()..]);
        let mut next = after.chars();
        let alone = !before.ends_with(|c| part(c) || c == '.')
            && match next.next() {
                // A dot goes on with a name, or ends the sentence.
                Some('.') => !next.next().is_some_and(part),
                Some(c) => !part(c),
                None => true,
            };
        if value.len() >= 8 || alone {
            out.push_str(&text[copied..at]);
            out.push_str(REDACTED);
            copied = at + value.len();
        }
    }
    out.push_str(&text[copied..]);
    out
}

#[cfg(test)]
mod tests;
