// SPDX-License-Identifier: Apache-2.0
//! The options of `format("rabbitmq")`, for reading a queue, reading a stream and writing.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivRabbitmqClientError,
};
use krishiv_common::secret::{REDACTED, SecretString};
use krishiv_exec::Result;
use krishiv_stream::inbox::receive::InboxLimits;
use serde_json::Value;

use crate::broker::Settings;
use crate::connect::{Login, Tls, Wire, holds_certificates, service_url};
use crate::error::RabbitError;

/// The name of the format.
pub const FORMAT: &str = "rabbitmq";

const CONNECTION: &[&str] = &[
    "url",
    "username",
    "password",
    "virtualHost",
    "tls",
    "tlsCaCertificate",
    "tlsClientCertificate",
    "tlsClientKey",
    "requestTimeoutMs",
    "reconnectTimeoutMs",
];
/// Options whose value never appears in an error.
const SECRET: &[&str] = &["password", "tlsClientKey"];

const QUEUE: &str = "queue";
const STREAM: &str = "stream";
const SUPER_STREAM: &str = "superStream";

const QUEUE_ONLY: &[&str] = &[
    QUEUE,
    "receivers",
    "inboxMaxBytes",
    "inboxMaxDelay",
    "inboxMaxBacklogBytes",
];
const STREAM_ONLY: &[&str] = &[
    STREAM,
    SUPER_STREAM,
    "advertisedAddresses",
    "failOnDataLoss",
    STARTING_OFFSETS,
    "startingTimestamp",
    ENDING_OFFSETS,
    "endingTimestamp",
    MAX_OFFSETS,
];
const HEADERS: &str = "includeHeaders";
const STARTING_OFFSETS: &str = "startingOffsets";
const ENDING_OFFSETS: &str = "endingOffsets";
pub(crate) const MAX_OFFSETS: &str = "maxOffsetsPerTrigger";

const MOST_RECEIVERS: u32 = 256;
const LONGEST_NAME: usize = 255;

/// Which streams are read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Streams {
    One(String),
    /// The partitions of a super stream.
    Super(String),
}

/// Where the read of one stream starts or ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    Earliest,
    Latest,
    /// Milliseconds since 1970.
    Time(i64),
    At(u64),
}

/// Where the read starts or ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Starting {
    All(Start),
    Splits(BTreeMap<String, Start>),
}

/// What a read of streams was given.
#[derive(Debug, Clone)]
pub(crate) struct StreamOptions {
    pub(crate) connection: Settings,
    pub(crate) streams: Streams,
    /// Connect to the address that the broker gives for the node of a stream.
    pub(crate) advertised: bool,
    pub(crate) fail_on_data_loss: bool,
    pub(crate) include_headers: bool,
    pub(crate) start: Starting,
    pub(crate) max_offsets: Option<u64>,
}

/// What a read of a queue was given.
#[derive(Debug, Clone)]
pub(crate) struct QueueOptions {
    pub(crate) connection: Settings,
    pub(crate) queue: String,
    pub(crate) receivers: u32,
    pub(crate) include_headers: bool,
    pub(crate) limits: InboxLimits,
}

/// What `writeStream.format("rabbitmq")` was given.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    pub(crate) connection: Settings,
    /// Empty for the default exchange, which routes to the queue named by the key.
    pub(crate) exchange: String,
    /// The key of every row; without it the column `routingKey` says.
    pub(crate) routing_key: Option<String>,
}

/// Whether the options read a queue; otherwise they read a stream.
///
/// # Errors
/// When not exactly one of `queue`, `stream` and `superStream` is given.
pub fn reads_queue(options: &BTreeMap<String, String>) -> Result<bool> {
    let get = getter(options);
    let given: Vec<&str> = [QUEUE, STREAM, SUPER_STREAM]
        .into_iter()
        .filter(|name| get(name).is_some())
        .collect();
    match given.as_slice() {
        [one] => Ok(*one == QUEUE),
        [] => Err(invalid(
            QUEUE,
            "",
            "give one of `queue`, `stream` and `superStream`",
        )),
        [_, second, ..] => Err(invalid(
            second,
            get(second).unwrap_or_default(),
            "only one of `queue`, `stream` and `superStream` can be read",
        )),
    }
}

impl QueueOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        let queue_read = reads_queue(options)?;
        if !queue_read {
            return Err(internal("the options of a stream were read as a queue's"));
        }
        let reason = "a queue has no positions; it is for a stream only";
        refuse(options, STREAM_ONLY, reason)?;
        let own = [QUEUE_ONLY, &[HEADERS]].concat();
        check_names(options, &own, "reading a queue has no such option")?;
        let get = getter(options);
        let defaults = InboxLimits::default();
        Ok(Self {
            connection: connection(&get, Wire::Amqp)?,
            queue: name(&get, QUEUE)?.unwrap_or_default(),
            receivers: receivers(&get)?,
            include_headers: flag(&get, HEADERS, false)?,
            limits: InboxLimits {
                max_bytes: match number(&get, "inboxMaxBytes")? {
                    Some(n) => usize::try_from(n).unwrap_or(usize::MAX),
                    None => defaults.max_bytes,
                },
                max_delay: timeout(&get, "inboxMaxDelay")?.unwrap_or(defaults.max_delay),
                max_backlog_bytes: number(&get, "inboxMaxBacklogBytes")?
                    .unwrap_or(defaults.max_backlog_bytes),
                ..defaults
            },
        })
    }
}

impl StreamOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        let batch = [ENDING_OFFSETS, "endingTimestamp"];
        refuse(options, &batch, "it is for a batch read only")?;
        Self::with(options, &STREAM_START)
    }

    /// The options of `spark.read`, and where the read ends.
    pub(crate) fn parse_batch(options: &BTreeMap<String, String>) -> Result<(Self, Starting)> {
        refuse(options, &[MAX_OFFSETS], "it is for a streaming read only")?;
        let parsed = Self::with(options, &BATCH_START)?;
        let end = BATCH_END.parse(&getter(options))?;
        Ok((parsed, end))
    }

    fn with(options: &BTreeMap<String, String>, side: &Side) -> Result<Self> {
        if reads_queue(options)? {
            let reason = "a queue can only be read by a streaming query; \
                          a read takes its messages away";
            return Err(invalid(QUEUE, "", reason));
        }
        refuse(options, QUEUE_ONLY, "it is for reading a queue only")?;
        let own = [STREAM_ONLY, &[HEADERS]].concat();
        check_names(options, &own, "reading a stream has no such option")?;
        let get = getter(options);
        let streams = match (name(&get, STREAM)?, name(&get, SUPER_STREAM)?) {
            (Some(one), _) => Streams::One(one),
            (None, many) => Streams::Super(many.unwrap_or_default()),
        };
        Ok(Self {
            connection: connection(&get, Wire::Stream)?,
            streams,
            advertised: flag(&get, "advertisedAddresses", true)?,
            fail_on_data_loss: flag(&get, "failOnDataLoss", true)?,
            include_headers: flag(&get, HEADERS, false)?,
            start: side.parse(&get)?,
            max_offsets: number(&get, MAX_OFFSETS)?,
        })
    }
}

impl SinkOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        let reading = [QUEUE_ONLY, STREAM_ONLY, &[HEADERS]].concat();
        let reason = "it is for reading only; a write names an `exchange` and a `routingKey`";
        refuse(options, &reading, reason)?;
        let own = ["exchange", "routingKey"];
        check_names(options, &own, "writing has no such option")?;
        let get = getter(options);
        for option in own {
            if let Some(v) = get(option).filter(|v| v.len() > LONGEST_NAME) {
                return Err(invalid(option, v, "it must be at most 255 bytes"));
            }
        }
        Ok(Self {
            connection: connection(&get, Wire::Amqp)?,
            exchange: get("exchange").unwrap_or_default().to_owned(),
            routing_key: get("routingKey").map(ToOwned::to_owned),
        })
    }
}

/// The two options that say where a read starts or ends, and the words they take.
struct Side {
    offsets: &'static str,
    timestamp: &'static str,
    words: &'static [(&'static str, Start)],
    default: Start,
}

const EARLIEST: (&str, Start) = ("earliest", Start::Earliest);
const LATEST: (&str, Start) = ("latest", Start::Latest);
const STREAM_START: Side = Side {
    offsets: STARTING_OFFSETS,
    timestamp: "startingTimestamp",
    words: &[LATEST, EARLIEST],
    default: Start::Latest,
};
const BATCH_START: Side = Side {
    words: &[EARLIEST],
    default: Start::Earliest,
    ..STREAM_START
};
const BATCH_END: Side = Side {
    offsets: ENDING_OFFSETS,
    timestamp: "endingTimestamp",
    words: &[LATEST],
    default: Start::Latest,
};

impl Side {
    fn parse<'a>(&self, get: &impl Fn(&str) -> Option<&'a str>) -> Result<Starting> {
        let (text, time) = match (get(self.offsets), get(self.timestamp)) {
            (None, None) => return Ok(Starting::All(self.default)),
            (Some(_), Some(time)) => {
                let reason = format!("`{}` is also given", self.offsets);
                return Err(invalid(self.timestamp, time, &reason));
            }
            pair => pair,
        };
        if let Some(time) = time {
            let ms = time.trim().parse::<i64>().ok().filter(|ms| *ms >= 0);
            let reason = "it must be a time in milliseconds since 1970";
            return ms
                .map(|ms| Starting::All(Start::Time(ms)))
                .ok_or_else(|| invalid(self.timestamp, time, reason));
        }
        let text = text.unwrap_or_default().trim();
        if let Some(start) = self.word(text) {
            return Ok(Starting::All(start));
        }
        let words: Vec<String> = self.words.iter().map(|(w, _)| format!("`{w}`")).collect();
        let words = words.join(" or ");
        let wrong = |what: &str| {
            let reason =
                format!("{what} must be {words}, or a JSON object of a stream's name and offset");
            invalid(self.offsets, text, &reason)
        };
        let splits: BTreeMap<String, Value> =
            serde_json::from_str(text).map_err(|_| wrong("it"))?;
        if splits.is_empty() {
            return Err(wrong("it"));
        }
        splits
            .into_iter()
            .map(|(split, value)| {
                let start = match &value {
                    Value::Number(n) => n.as_u64().map(Start::At),
                    Value::String(s) => self.word(s).or_else(|| s.parse().ok().map(Start::At)),
                    _ => None,
                };
                let start = start.ok_or_else(|| wrong(&format!("the offset of `{split}`")))?;
                Ok((split, start))
            })
            .collect::<Result<_>>()
            .map(Starting::Splits)
    }

    fn word(&self, text: &str) -> Option<Start> {
        let mut words = self.words.iter();
        words
            .find(|(word, _)| word.eq_ignore_ascii_case(text))
            .map(|(_, start)| *start)
    }
}

/// The name of a queue or stream.
fn name<'a>(get: &impl Fn(&str) -> Option<&'a str>, option: &str) -> Result<Option<String>> {
    match get(option) {
        Some(v) if v.is_empty() || v.len() > LONGEST_NAME => {
            Err(invalid(option, v, "it must have 1 to 255 bytes"))
        }
        name => Ok(name.map(ToOwned::to_owned)),
    }
}

fn receivers<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<u32> {
    const NAME: &str = "receivers";
    match number(get, NAME)? {
        None => Ok(1),
        Some(n) => u32::try_from(n)
            .ok()
            .filter(|n| *n <= MOST_RECEIVERS)
            .ok_or_else(|| {
                let reason = format!("it must be at most {MOST_RECEIVERS}");
                invalid(NAME, get(NAME).unwrap_or_default(), &reason)
            }),
    }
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

fn connection<'a>(get: &impl Fn(&str) -> Option<&'a str>, wire: Wire) -> Result<Settings> {
    const URL: &str = "url";
    let url = get(URL).ok_or_else(|| invalid(URL, "", "it is required"))?;
    let (plain, secure) = match wire {
        Wire::Amqp => ("amqp", "amqps"),
        Wire::Stream => ("rabbitmq-stream", "rabbitmq-stream+tls"),
    };
    let (servers, encrypted, given) = service_url(url).ok_or_else(|| {
        let reason = format!(
            "it must be `{secure}://host:port`, or `{plain}://` with `tls` = `false`; \
             commas part several hosts, and the login and virtual host have their own options"
        );
        // It could hold a password.
        invalid(URL, REDACTED, &reason)
    })?;
    if given != wire {
        let reason = match wire {
            Wire::Amqp => "queues and writes need `amqps://` or `amqp://`",
            Wire::Stream => "a stream needs `rabbitmq-stream+tls://` or `rabbitmq-stream://`",
        };
        return Err(invalid(URL, url, reason));
    }
    let tls = flag(get, "tls", true)?;
    if tls != encrypted {
        let reason = if tls {
            format!(
                "the connection would not be encrypted; use `{secure}://`, or set `tls` to `false`"
            )
        } else {
            format!("`tls` is `false`; use `{plain}://`")
        };
        return Err(invalid(URL, url, &reason));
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
    // Said here, not at the first connection.
    for name in ["tlsCaCertificate", "tlsClientCertificate"] {
        if get(name).is_some_and(|pem| !holds_certificates(pem)) {
            let reason = "it must be the text of PEM certificates, not the name of a file";
            return Err(invalid(name, REDACTED, reason));
        }
    }
    let (user, password) = (get("username"), get("password"));
    match (user, password) {
        (Some(_), None) => return Err(invalid("password", "", "`username` needs it")),
        (None, Some(_)) => return Err(invalid("username", "", "`password` needs it")),
        (None, None) if identity.is_none() => {
            let reason = "it is required, unless a client certificate is given";
            return Err(invalid("username", "", reason));
        }
        _ => {}
    }
    Ok(Settings {
        servers,
        tls: tls.then(|| Tls {
            ca: get("tlsCaCertificate").map(ToOwned::to_owned),
            identity,
        }),
        login: Login {
            user: user.map(ToOwned::to_owned),
            password: password.map(SecretString::new),
        },
        virtual_host: get("virtualHost").unwrap_or("/").to_owned(),
        timeout: timeout(get, "requestTimeoutMs")?.unwrap_or(Duration::from_secs(30)),
        reconnect: timeout(get, "reconnectTimeoutMs")?.unwrap_or(Duration::from_secs(300)),
    })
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
pub(crate) fn client_error(operation: &str, error: &RabbitError) -> KrishivError {
    tracing::warn!(operation, detail = error.log_detail(), "RabbitMQ: {error}");
    KrishivRabbitmqClientError {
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
