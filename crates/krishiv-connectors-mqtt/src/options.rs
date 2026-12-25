// SPDX-License-Identifier: Apache-2.0
//! The options of `format("mqtt")` for reading and for writing, and the errors of both.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivMqttClientError,
};
use krishiv_common::secret::{REDACTED, SecretString};
use krishiv_exec::Result;
use krishiv_stream::inbox::receive::InboxLimits;

use crate::client::Settings;
use crate::connect::{Login, Tls, holds_certificates, service_url};
use crate::error::MqttError;
use crate::packet::{Qos, Version};

/// The format's name.
pub(crate) const FORMAT: &str = "mqtt";

const CONNECTION: [&str; 11] = [
    "url",
    "username",
    "password",
    "tls",
    "tlsCaCertificate",
    "tlsClientCertificate",
    "tlsClientKey",
    "protocolVersion",
    "requestTimeoutMs",
    "reconnectTimeoutMs",
    "qos",
];
const READING: [&str; 8] = [
    "topics",
    "receivers",
    "sessionExpirySeconds",
    "failOnDataLoss",
    "includeHeaders",
    "inboxMaxBytes",
    "inboxMaxDelay",
    "inboxMaxBacklogBytes",
];
const WRITING: [&str; 2] = ["topic", "retain"];
/// Options of the sources that have positions.
const POSITIONS: [&str; 5] = [
    "startingOffsets",
    "startingTimestamp",
    "endingOffsets",
    "endingTimestamp",
    "maxOffsetsPerTrigger",
];
/// The options whose values never show.
const SECRET: [&str; 2] = ["password", "tlsClientKey"];

/// A lane holds one connection and one directory; more than this is a mistake.
const MAX_RECEIVERS: usize = 256;

/// What `readStream.format("mqtt")` was given.
#[derive(Debug, Clone)]
pub(crate) struct SourceOptions {
    pub(crate) connection: Settings,
    /// Topic filters, sorted and each once.
    pub(crate) topics: Vec<String>,
    pub(crate) qos: Qos,
    pub(crate) receivers: u32,
    /// Seconds the broker keeps a session without a connection; the largest value means for ever.
    pub(crate) expiry: u32,
    pub(crate) fail_on_data_loss: bool,
    pub(crate) include_headers: bool,
    pub(crate) limits: InboxLimits,
}

/// What `writeStream.format("mqtt")` was given.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    pub(crate) connection: Settings,
    /// The topic of every row; without it the column `topic` says.
    pub(crate) topic: Option<String>,
    pub(crate) qos: Qos,
    pub(crate) retain: bool,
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
        let qos = qos(&get)?;
        if qos == Qos::AtMostOnce {
            let reason = "it must be 1 or 2; with 0 nothing tells whether a message arrived";
            return Err(invalid("qos", "0", reason));
        }
        let topic = get("topic")
            .map(|text| match is_topic(text) {
                true => Ok(text.to_owned()),
                false => Err(invalid(
                    "topic",
                    text,
                    "it must be a topic name, without `+` and `#`",
                )),
            })
            .transpose()?;
        Ok(Self {
            connection: connection(&get)?,
            topic,
            qos,
            retain: flag(&get, "retain", false)?,
        })
    }
}

impl SourceOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        let reason = "an MQTT broker has no positions to read from; a stream gets the messages \
                      that arrive after its first start";
        refuse(options, &POSITIONS, reason)?;
        check_names(options, &READING, "there is no such option for reading")?;
        let get = getter(options);
        let connection = connection(&get)?;
        let receivers = bounded(&get, "receivers", MAX_RECEIVERS)?.unwrap_or(1);
        if receivers > 1 && connection.version == Version::V311 {
            let reason = "more than one needs shared subscriptions, which `protocolVersion` = \
                          `3.1.1` does not have";
            return Err(invalid("receivers", &receivers.to_string(), reason));
        }
        let defaults = InboxLimits::default();
        Ok(Self {
            topics: topics(&get)?,
            qos: qos(&get)?,
            receivers,
            expiry: bounded(&get, "sessionExpirySeconds", u32::MAX as usize)?.unwrap_or(u32::MAX),
            fail_on_data_loss: flag(&get, "failOnDataLoss", true)?,
            include_headers: flag(&get, "includeHeaders", false)?,
            limits: InboxLimits {
                max_bytes: number(&get, "inboxMaxBytes")?.map_or(defaults.max_bytes, |n| {
                    usize::try_from(n).unwrap_or(usize::MAX)
                }),
                max_delay: timeout(&get, "inboxMaxDelay")?.unwrap_or(defaults.max_delay),
                max_backlog_bytes: number(&get, "inboxMaxBacklogBytes")?
                    .unwrap_or(defaults.max_backlog_bytes),
                ..defaults
            },
            connection,
        })
    }
}

/// Whether messages can be published to `topic`.
pub(crate) fn is_topic(topic: &str) -> bool {
    !topic.is_empty() && u16::try_from(topic.len()).is_ok() && !topic.contains(['+', '#', '\0'])
}

/// Whether `filter` follows the protocol: `+` is a whole level, and `#` is the whole last one.
fn is_filter(filter: &str) -> bool {
    let levels = filter.split('/').count();
    let level = |(i, level): (usize, &str)| match level {
        "+" => true,
        "#" => i + 1 == levels,
        _ => !level.contains(['+', '#', '\0']),
    };
    // Room is left for the prefix of a shared subscription.
    !filter.is_empty() && filter.len() <= 60_000 && filter.split('/').enumerate().all(level)
}

fn topics<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Vec<String>> {
    const TOPICS: &str = "topics";
    let text = get(TOPICS).ok_or_else(|| invalid(TOPICS, "", "it is required"))?;
    let topics: BTreeSet<&str> = text.split(',').map(str::trim).collect();
    if topics.iter().any(|filter| !is_filter(filter)) {
        let reason = "it must be topic filters with commas between them; `+` stands for one level \
                      and `#`, at the end, for all that follow";
        return Err(invalid(TOPICS, text, reason));
    }
    if topics.iter().any(|filter| filter.starts_with("$share/")) {
        let reason = "shared subscriptions are made by `receivers`";
        return Err(invalid(TOPICS, text, reason));
    }
    Ok(topics.into_iter().map(ToOwned::to_owned).collect())
}

fn qos<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Qos> {
    match get("qos") {
        None | Some("1") => Ok(Qos::AtLeastOnce),
        Some("0") => Ok(Qos::AtMostOnce),
        Some("2") => Ok(Qos::ExactlyOnce),
        Some(text) => Err(invalid("qos", text, "it must be 0, 1 or 2")),
    }
}

fn version<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Version> {
    match get("protocolVersion") {
        None | Some("5" | "5.0") => Ok(Version::V5),
        Some("3.1.1") => Ok(Version::V311),
        Some(text) => Err(invalid(
            "protocolVersion",
            text,
            "it must be `5` or `3.1.1`",
        )),
    }
}

/// A whole number from 1 to `most`.
fn bounded<'a>(
    get: &impl Fn(&str) -> Option<&'a str>,
    name: &str,
    most: usize,
) -> Result<Option<u32>> {
    let Some(text) = get(name) else {
        return Ok(None);
    };
    match text.trim().parse::<u32>() {
        Ok(n) if n >= 1 && n as usize <= most => Ok(Some(n)),
        _ => {
            let reason = format!("it must be a whole number from 1 to {most}");
            Err(invalid(name, text, &reason))
        }
    }
}

/// How to reach the brokers. Plain text is only for who asks for it.
fn connection<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Settings> {
    const URL: &str = "url";
    let url = get(URL).ok_or_else(|| invalid(URL, "", "it is required"))?;
    let (servers, encrypted) = service_url(url).ok_or_else(|| {
        let reason = "it must be `mqtts://host:port`, or `mqtt://` with `tls` = `false`; \
                      commas part several hosts";
        // It could hold a password in a place where none belongs.
        invalid(URL, REDACTED, reason)
    })?;
    let tls = flag(get, "tls", true)?;
    if tls != encrypted {
        let reason = if tls {
            "the connection would not be encrypted; use `mqtts://`, or set `tls` to `false`"
        } else {
            "`tls` is `false`; use `mqtt://`"
        };
        return Err(invalid(URL, url, reason));
    }
    const FILES: [&str; 3] = ["tlsCaCertificate", "tlsClientCertificate", "tlsClientKey"];
    if !tls && let Some(name) = FILES.into_iter().find(|name| get(name).is_some()) {
        return Err(invalid(name, REDACTED, "`tls` is `false`"));
    }
    // Said here, not at the first connection.
    for name in ["tlsCaCertificate", "tlsClientCertificate"] {
        if get(name).is_some_and(|pem| !holds_certificates(pem)) {
            let reason = "it must be the text of PEM certificates, not the name of a file";
            return Err(invalid(name, REDACTED, reason));
        }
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
    let login = match (get("username"), get("password")) {
        (None, Some(_)) if version(get)? == Version::V311 => {
            let reason = "`protocolVersion` = `3.1.1` sends a password only with a `username`";
            return Err(invalid("password", REDACTED, reason));
        }
        (user, password) => Login {
            user: user.map(ToOwned::to_owned),
            password: password.map(SecretString::new),
        },
    };
    Ok(Settings {
        servers,
        tls: tls.then(|| Tls {
            ca: get("tlsCaCertificate").map(ToOwned::to_owned),
            identity,
        }),
        login,
        version: version(get)?,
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
pub(crate) fn client_error(operation: &str, error: &MqttError) -> KrishivError {
    tracing::warn!(operation, detail = error.log_detail(), "MQTT: {error}");
    KrishivMqttClientError {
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
