// SPDX-License-Identifier: Apache-2.0
//! The options of `format("pulsar")` for reading and for writing, and the errors of both.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivPulsarClientError,
};
use krishiv_common::secret::{REDACTED, SecretString};
use krishiv_exec::Result;
use regex::Regex;
use serde_json::Value;

use crate::client::Settings;
use crate::connect::{Login, Tls, service_url};
use crate::error::PulsarError;
use crate::offset::Position;
use crate::proto::{CompressionType, Schema, schema};

/// The format's name.
pub(crate) const FORMAT: &str = "pulsar";

/// Options of the connection, for reading and writing.
const CONNECTION: [&str; 7] = [
    "serviceUrl",
    "tls",
    "tlsCaCertificate",
    "tlsClientCertificate",
    "tlsClientKey",
    "token",
    "requestTimeoutMs",
];

/// Options for reading only.
const READING: [&str; 9] = [
    "topic",
    "topics",
    "topicsPattern",
    "startingOffsets",
    "startingTimestamp",
    "failOnDataLoss",
    "maxOffsetsPerTrigger",
    "receiverQueueSize",
    "includeHeaders",
];

/// Options for a batch read.
const BATCH: [&str; 10] = [
    "topic",
    "topics",
    "topicsPattern",
    "startingOffsets",
    "startingTimestamp",
    "endingOffsets",
    "endingTimestamp",
    "failOnDataLoss",
    "receiverQueueSize",
    "includeHeaders",
];

const STREAM_ONLY: [&str; 1] = ["maxOffsetsPerTrigger"];

const BATCH_ONLY: [&str; 2] = ["endingOffsets", "endingTimestamp"];

/// Options for writing only.
const WRITING: [&str; 6] = [
    "topic",
    "deliveryTimeoutMs",
    "compression",
    "chunking",
    "schemaType",
    "schemaDefinition",
];

/// Options whose values never reach an error message.
const SECRET: [&str; 2] = ["token", "tlsClientKey"];

/// Where a partition known at the start of the query begins, or where a batch read of it ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Start {
    Earliest,
    Latest,
    Time(i64),
    At(Position),
}

/// Where the query begins, or where a batch read ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Starting {
    /// The same in every partition.
    All(Start),
    /// By the full name of a topic or of its partition.
    Splits(BTreeMap<String, Start>),
}

/// Which topics a query reads, by their full names.
#[derive(Debug, Clone)]
pub(crate) enum Topics {
    Named(Vec<String>),
    /// All topics of a namespace whose full name matches.
    Pattern {
        namespace: String,
        pattern: Regex,
    },
}

/// The options for reading, checked.
#[derive(Debug, Clone)]
pub(crate) struct PulsarOptions {
    pub(crate) connection: Settings,
    pub(crate) topics: Topics,
    pub(crate) starting: Starting,
    pub(crate) fail_on_data_loss: bool,
    pub(crate) max_offsets_per_trigger: Option<u64>,
    /// How many messages a broker may send ahead.
    pub(crate) receiver_queue_size: u32,
    pub(crate) include_headers: bool,
}

/// The options for writing, checked.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    pub(crate) connection: Settings,
    /// Where all rows go. Without it, each row names its topic.
    pub(crate) topic: Option<String>,
    /// How long one message is tried.
    pub(crate) delivery_timeout: Duration,
    pub(crate) compression: CompressionType,
    /// Whether a message over the broker's limit is cut into chunks.
    pub(crate) chunking: bool,
    pub(crate) schema: Option<Schema>,
}

/// Refuses an option that is neither the connection's nor in `own`.
fn check_names(options: &BTreeMap<String, String>, own: &[&str], reason: &str) -> Result<()> {
    let known = |name: &str| {
        let mut all = CONNECTION.iter().chain(own);
        all.any(|k| k.eq_ignore_ascii_case(name))
    };
    if let Some(name) = options.keys().find(|name| !known(name)) {
        // The value may be a secret under a misspelled name.
        return Err(invalid(name, REDACTED, reason));
    }
    let mut seen = BTreeSet::new();
    for name in options.keys() {
        if !seen.insert(name.to_ascii_lowercase()) {
            let reason = "it is given more than once; option names ignore case";
            return Err(invalid(name, REDACTED, reason));
        }
    }
    Ok(())
}

/// Refuses the options of the other kind of read.
fn refuse(options: &BTreeMap<String, String>, others: &[&str], reason: &str) -> Result<()> {
    let other = |name: &str| others.iter().any(|o| o.eq_ignore_ascii_case(name));
    match options.iter().find(|(name, _)| other(name)) {
        Some((name, value)) => Err(invalid(name, value, reason)),
        None => Ok(()),
    }
}

/// Looks an option up; names ignore case.
fn getter<'a>(options: &'a BTreeMap<String, String>) -> impl Fn(&str) -> Option<&'a str> {
    move |name| {
        options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

impl SinkOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        check_names(options, &WRITING, "there is no such option for writing")?;
        let get = getter(options);
        Ok(Self {
            connection: connection(&get)?,
            topic: get("topic").map(|text| topic("topic", text)).transpose()?,
            delivery_timeout: timeout(&get, "deliveryTimeoutMs")?
                .unwrap_or(Duration::from_secs(120)),
            compression: compression(&get)?,
            chunking: flag(&get, "chunking", false)?,
            schema: schema(&get)?,
        })
    }
}

impl PulsarOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        refuse(options, &BATCH_ONLY, "it is for a batch read only")?;
        check_names(options, &READING, "there is no such option for reading")?;
        let get = getter(options);
        Self::reading(&get, &STREAM_START)
    }

    /// The options of a batch read, and where it ends.
    pub(crate) fn parse_batch(options: &BTreeMap<String, String>) -> Result<(Self, Starting)> {
        refuse(options, &STREAM_ONLY, "it is for a streaming read only")?;
        check_names(options, &BATCH, "there is no such option for reading")?;
        let get = getter(options);
        Ok((Self::reading(&get, &BATCH_START)?, BATCH_END.parse(&get)?))
    }

    fn reading<'a>(get: &impl Fn(&str) -> Option<&'a str>, start: &Side) -> Result<Self> {
        Ok(Self {
            connection: connection(get)?,
            topics: topics(get)?,
            starting: start.parse(get)?,
            fail_on_data_loss: flag(get, "failOnDataLoss", true)?,
            max_offsets_per_trigger: number(get, "maxOffsetsPerTrigger")?,
            receiver_queue_size: receiver_queue_size(get)?,
            include_headers: flag(get, "includeHeaders", false)?,
        })
    }
}

/// How to reach the brokers. Plain text is only for who asks for it.
fn connection<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Settings> {
    const URL: &str = "serviceUrl";
    let url = get(URL).ok_or_else(|| invalid(URL, "", "it is required"))?;
    let (servers, encrypted) = service_url(url).ok_or_else(|| {
        let reason = "it must be `pulsar+ssl://host:port`, or `pulsar://` with `tls` = `false`; \
                      commas part several hosts";
        // It could hold a password in a place where none belongs.
        invalid(URL, REDACTED, reason)
    })?;
    let tls = flag(get, "tls", true)?;
    if tls != encrypted {
        let reason = if tls {
            "the connection would not be encrypted; use `pulsar+ssl://`, or set `tls` to `false`"
        } else {
            "`tls` is `false`; use `pulsar://`"
        };
        return Err(invalid(URL, url, reason));
    }
    const FILES: [&str; 3] = ["tlsCaCertificate", "tlsClientCertificate", "tlsClientKey"];
    if !tls && let Some(name) = FILES.into_iter().find(|name| get(name).is_some()) {
        return Err(invalid(name, REDACTED, "`tls` is `false`"));
    }
    let identity = match (get("tlsClientCertificate"), get("tlsClientKey")) {
        (Some(certificate), Some(key)) => Some((certificate.to_owned(), SecretString::new(key))),
        (Some(_), None) => {
            return Err(invalid(
                "tlsClientKey",
                "",
                "`tlsClientCertificate` needs it",
            ));
        }
        (None, Some(_)) => {
            return Err(invalid(
                "tlsClientCertificate",
                "",
                "`tlsClientKey` needs it",
            ));
        }
        (None, None) => None,
    };
    let login = match (get("token"), &identity) {
        (Some(token), _) => Login::Token(SecretString::new(token)),
        (None, Some(_)) => Login::Certificate,
        (None, None) => Login::Nobody,
    };
    Ok(Settings {
        servers,
        tls: tls.then(|| Tls {
            ca: get("tlsCaCertificate").map(ToOwned::to_owned),
            identity,
        }),
        login,
        timeout: timeout(get, "requestTimeoutMs")?.unwrap_or(Duration::from_secs(30)),
    })
}

/// The full name `persistent://tenant/namespace/topic`.
pub(crate) fn full_name(text: &str) -> Option<String> {
    let rest = match text.split_once("://") {
        Some(("persistent", rest)) => rest,
        Some(_) => return None,
        None => text,
    };
    let clean = |part: &&str| {
        !part.is_empty() && !part.contains(|c: char| c.is_whitespace() || c.is_control())
    };
    let parts: Vec<&str> = rest.split('/').collect();
    if !parts.iter().all(clean) {
        return None;
    }
    match parts[..] {
        [topic] if !text.contains("://") => Some(format!("persistent://public/default/{topic}")),
        [tenant, namespace, topic] => Some(format!("persistent://{tenant}/{namespace}/{topic}")),
        _ => None,
    }
}

const TOPIC: &str = "it must be a topic's name or `persistent://tenant/namespace/topic`; \
                     a topic that is not persistent cannot be used";

fn topic(option: &str, text: &str) -> Result<String> {
    full_name(text.trim()).ok_or_else(|| invalid(option, text, TOPIC))
}

fn topics<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Topics> {
    const PATTERN: &str = "topicsPattern";
    const ONE: &str = "set one of `topic`, `topics` and `topicsPattern`";
    match (get("topic"), get("topics"), get(PATTERN)) {
        (Some(text), None, None) => Ok(Topics::Named(vec![topic("topic", text)?])),
        (None, Some(text), None) => {
            let mut names = text
                .split(',')
                .map(|name| topic("topics", name))
                .collect::<Result<Vec<_>>>()?;
            names.sort_unstable();
            names.dedup();
            Ok(Topics::Named(names))
        }
        (None, None, Some(text)) => {
            // The namespace is no pattern: only its own topics are listed.
            let rest = text.strip_prefix("persistent://").unwrap_or(text);
            let mut parts = rest.splitn(3, '/');
            let (namespace, name) = match (parts.next(), parts.next(), parts.next()) {
                (Some(tenant), Some(namespace), Some(name)) => {
                    (format!("{tenant}/{namespace}"), name)
                }
                (Some(name), None, None) if rest == text => ("public/default".to_owned(), name),
                _ => {
                    return Err(invalid(
                        PATTERN,
                        text,
                        "it must be `tenant/namespace/pattern`",
                    ));
                }
            };
            let literal = |c: char| c.is_ascii_alphanumeric() || "/-_=:.".contains(c);
            if !namespace.chars().all(literal) || name.is_empty() {
                let reason = "the tenant and the namespace must be names, without a pattern";
                return Err(invalid(PATTERN, text, reason));
            }
            let prefix = regex::escape(&format!("persistent://{namespace}/"));
            let pattern = Regex::new(&format!("^{prefix}(?:{name})$"))
                .map_err(|_| invalid(PATTERN, text, "it is not a regular expression"))?;
            Ok(Topics::Pattern { namespace, pattern })
        }
        (None, None, None) => Err(invalid("topic", "", ONE)),
        (one, other, _) => {
            let (name, value) = match (one, other) {
                (Some(value), _) => ("topic", value),
                (None, value) => ("topics", value.unwrap_or_default()),
            };
            Err(invalid(name, value, ONE))
        }
    }
}

fn receiver_queue_size<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<u32> {
    const NAME: &str = "receiverQueueSize";
    let Some(n) = number(get, NAME)? else {
        return Ok(500);
    };
    let small = u32::try_from(n).ok().filter(|n| *n <= 10_000);
    small.ok_or_else(|| invalid(NAME, &n.to_string(), "it must be at most 10000"))
}

fn compression<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<CompressionType> {
    let text = get("compression").unwrap_or("none");
    match text.to_ascii_lowercase().as_str() {
        "none" => Ok(CompressionType::None),
        "lz4" => Ok(CompressionType::Lz4),
        "zlib" => Ok(CompressionType::Zlib),
        "zstd" => Ok(CompressionType::Zstd),
        "snappy" => Ok(CompressionType::Snappy),
        _ => {
            let reason = "it must be `none`, `lz4`, `zlib`, `zstd` or `snappy`";
            Err(invalid("compression", text, reason))
        }
    }
}

/// The schema a topic is told; the values stay the bytes of the row.
fn schema<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Option<Schema>> {
    use schema::Type;
    let definition = get("schemaDefinition");
    let kind = get("schemaType").unwrap_or("bytes");
    let (r#type, defined) = match kind.to_ascii_lowercase().as_str() {
        "bytes" => (None, false),
        "string" => (Some(Type::String), false),
        "json" => (Some(Type::Json), true),
        "avro" => (Some(Type::Avro), true),
        "protobuf" => (Some(Type::Protobuf), true),
        _ => {
            let reason = "it must be `bytes`, `string`, `json`, `avro` or `protobuf`";
            return Err(invalid("schemaType", kind, reason));
        }
    };
    match definition {
        None if defined => {
            let reason = "`schemaType` needs the schema, as an Avro schema in JSON";
            return Err(invalid("schemaDefinition", "", reason));
        }
        Some(text) if !defined => {
            let reason = "it is for the schema types `json`, `avro` and `protobuf`";
            return Err(invalid("schemaDefinition", text, reason));
        }
        Some(text) if serde_json::from_str::<Value>(text).is_err() => {
            return Err(invalid("schemaDefinition", text, "it is not JSON"));
        }
        _ => {}
    }
    Ok(r#type.map(|r#type| Schema {
        name: String::new(),
        schema_data: definition.unwrap_or_default().to_owned().into(),
        r#type: r#type as i32,
        properties: Vec::new(),
    }))
}

/// The options that give one side of a read.
struct Side {
    offsets: &'static str,
    timestamp: &'static str,
    /// The words the side takes, the default one first.
    words: &'static [(&'static str, Start)],
}

const STREAM_START: Side = Side {
    offsets: "startingOffsets",
    timestamp: "startingTimestamp",
    words: &[("latest", Start::Latest), ("earliest", Start::Earliest)],
};

const BATCH_START: Side = Side {
    words: &[("earliest", Start::Earliest)],
    ..STREAM_START
};

const BATCH_END: Side = Side {
    offsets: "endingOffsets",
    timestamp: "endingTimestamp",
    words: &[("latest", Start::Latest)],
};

impl Side {
    fn parse<'a>(&self, get: &impl Fn(&str) -> Option<&'a str>) -> Result<Starting> {
        let offsets = get(self.offsets);
        if let Some(text) = get(self.timestamp) {
            if offsets.is_some() {
                let reason = format!("`{}` is set too; set one of them", self.offsets);
                return Err(invalid(self.timestamp, text, &reason));
            }
            let ms = text.trim().parse::<i64>().ok().filter(|ms| *ms >= 0);
            return ms.map(|ms| Starting::All(Start::Time(ms))).ok_or_else(|| {
                invalid(self.timestamp, text, "it must be milliseconds since 1970")
            });
        }
        let default = self.words.first().map_or("", |(word, _)| *word);
        let text = offsets.map_or(default, str::trim);
        if let Some(start) = self.word(text) {
            return Ok(Starting::All(start));
        }
        let bad = || {
            let words: Vec<_> = self.words.iter().map(|(w, _)| format!("`{w}`")).collect();
            let words = words.join(", ");
            let reason = format!(
                "it must be {words} or a JSON object of topic partitions, each with {words} or \
                 `<ledger>:<entry>` or `<ledger>:<entry>:<batch index>`, as strings"
            );
            invalid(self.offsets, text, &reason)
        };
        let Ok(Value::Object(splits)) = serde_json::from_str::<Value>(text) else {
            return Err(bad());
        };
        if splits.is_empty() {
            return Err(bad());
        }
        splits
            .into_iter()
            .map(|(split, start)| {
                let start = start
                    .as_str()
                    .and_then(|s| self.word(s).or_else(|| position(s)));
                let split = full_name(&split).ok_or_else(bad)?;
                Ok((split, start.ok_or_else(bad)?))
            })
            .collect::<Result<_>>()
            .map(Starting::Splits)
    }

    fn word(&self, text: &str) -> Option<Start> {
        let mut words = self.words.iter();
        words
            .find(|(word, _)| text.eq_ignore_ascii_case(word))
            .map(|(_, start)| start.clone())
    }
}

fn position(text: &str) -> Option<Start> {
    Position::parse(text).map(Start::At)
}

fn flag<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str, default: bool) -> Result<bool> {
    match get(name) {
        None => Ok(default),
        Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
        Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
        Some(v) => Err(invalid(name, v, "it must be `true` or `false`")),
    }
}

/// A time in milliseconds, at most a day: a longer one could overflow the clock it is added to.
fn timeout<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str) -> Result<Option<Duration>> {
    const DAY_MS: u64 = 86_400_000;
    match number(get, name)? {
        Some(ms) if ms > DAY_MS => Err(invalid(
            name,
            get(name).unwrap_or_default(),
            "it must be at most 86400000 (one day)",
        )),
        ms => Ok(ms.map(Duration::from_millis)),
    }
}

/// A number of at least 1.
fn number<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str) -> Result<Option<u64>> {
    get(name)
        .map(|v| {
            v.trim()
                .parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid(name, v, "it must be a whole number above 0"))
        })
        .transpose()
}

pub(crate) fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    let value = if SECRET.iter().any(|s| s.eq_ignore_ascii_case(option)) && !value.is_empty() {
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

/// The error of a call; what the broker wrote goes to the log only.
pub(crate) fn client_error(operation: &str, error: &PulsarError) -> KrishivError {
    tracing::warn!(operation, detail = error.log_detail(), "Pulsar: {error}");
    KrishivPulsarClientError {
        operation: operation.to_owned(),
        reason: error.to_string(),
    }
    .into()
}

pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
