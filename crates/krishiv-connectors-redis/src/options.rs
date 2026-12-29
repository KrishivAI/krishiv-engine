// SPDX-License-Identifier: Apache-2.0
//! The options of `format("redis-streams")` for reading and for writing, and the errors of both.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivRedisClientError,
};
use krishiv_common::secret::{REDACTED, SecretString};
use krishiv_exec::Result;
use serde_json::Value;

use crate::client::{Login, Node, Settings, Tls, split_address};
use crate::error::RedisFailure;
use crate::reply::EntryId;

/// The format's name.
pub(crate) const FORMAT: &str = "redis-streams";

/// Options of the connection, for reading and writing.
const CONNECTION: [&str; 13] = [
    "servers",
    "streamKey",
    "username",
    "password",
    "database",
    "tls",
    "tlsCaCertificate",
    "tlsClientCertificate",
    "tlsClientKey",
    "sentinelMaster",
    "sentinelUsername",
    "sentinelPassword",
    "requestTimeoutMs",
];

/// Options for reading only.
const READING: [&str; 6] = [
    "startingOffsets",
    "startingTimestamp",
    "failOnDataLoss",
    "maxOffsetsPerTrigger",
    "maxRecordsPerFetch",
    "valueField",
];

/// Options for a batch read.
const BATCH: [&str; 7] = [
    "startingOffsets",
    "startingTimestamp",
    "endingOffsets",
    "endingTimestamp",
    "failOnDataLoss",
    "maxRecordsPerFetch",
    "valueField",
];

const STREAM_ONLY: [&str; 1] = ["maxOffsetsPerTrigger"];

const BATCH_ONLY: [&str; 2] = ["endingOffsets", "endingTimestamp"];

/// Options for writing only.
const WRITING: [&str; 3] = ["maxLength", "deliveryTimeoutMs", "valueField"];

/// Options whose values never reach an error message.
const SECRET: [&str; 3] = ["password", "sentinelPassword", "tlsClientKey"];

/// Where a query begins, or where a batch read ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    Earliest,
    Latest,
    /// After this id. An option names the first entry that is not before the place, which is the one after it.
    After(EntryId),
}

/// Which stream, and how to reach it.
#[derive(Debug, Clone)]
pub(crate) struct Connection {
    /// The stream's key.
    pub(crate) stream: String,
    pub(crate) client: Settings,
}

/// The options for reading, checked.
#[derive(Debug, Clone)]
pub(crate) struct RedisOptions {
    pub(crate) connection: Connection,
    pub(crate) starting: Start,
    pub(crate) fail_on_data_loss: bool,
    pub(crate) max_offsets_per_trigger: Option<u64>,
    pub(crate) max_records_per_fetch: usize,
    /// The field of an entry that the column `value` shows.
    pub(crate) value_field: String,
}

/// The options for writing, checked.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    pub(crate) connection: Connection,
    /// Trims the stream to about this many entries.
    pub(crate) max_length: Option<u64>,
    /// How long one request's entries are tried.
    pub(crate) delivery_timeout: Duration,
    /// The field that the column `value` is written to.
    pub(crate) value_field: String,
}

/// Refuses an option that is neither the connection's nor in `own`.
fn check_names(options: &BTreeMap<String, String>, own: &[&str], reason: &str) -> Result<()> {
    let known = |name: &str| {
        let mut all = CONNECTION.iter().chain(own);
        all.any(|k| k.eq_ignore_ascii_case(name))
    };
    match options.keys().find(|name| !known(name)) {
        // The value may be a secret under a misspelled name.
        Some(name) => Err(invalid(name, REDACTED, reason)),
        None => Ok(()),
    }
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
            connection: Connection::parse(&get)?,
            max_length: number(&get, "maxLength")?,
            delivery_timeout: timeout(&get, "deliveryTimeoutMs")?
                .unwrap_or(Duration::from_secs(120)),
            value_field: value_field(&get),
        })
    }
}

impl Connection {
    fn parse<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Self> {
        let stream = get("streamKey").unwrap_or_default();
        if stream.is_empty() {
            return Err(invalid("streamKey", "", "it is required"));
        }
        let sentinel_master = get("sentinelMaster").map(ToOwned::to_owned);
        if sentinel_master.is_none() {
            for option in ["sentinelUsername", "sentinelPassword"] {
                if get(option).is_some() {
                    return Err(invalid(option, "", "it is for `sentinelMaster` only"));
                }
            }
        }
        Ok(Self {
            stream: stream.to_owned(),
            client: Settings {
                servers: servers(get)?,
                sentinel_master,
                sentinel_login: login(get, "sentinelUsername", "sentinelPassword")?,
                login: login(get, "username", "password")?,
                tls: tls(get)?,
                database: database(get)?,
                timeout: timeout(get, "requestTimeoutMs")?.unwrap_or(Duration::from_secs(30)),
            },
        })
    }
}

impl RedisOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        refuse(options, &BATCH_ONLY, "it is for a batch read only")?;
        check_names(options, &READING, "there is no such option for reading")?;
        let get = getter(options);
        let connection = Connection::parse(&get)?;
        Ok(Self {
            starting: STREAM_START.parse(&get, &connection.stream)?,
            connection,
            fail_on_data_loss: flag(&get, "failOnDataLoss", true)?,
            max_offsets_per_trigger: number(&get, "maxOffsetsPerTrigger")?,
            max_records_per_fetch: max_records_per_fetch(&get)?,
            value_field: value_field(&get),
        })
    }

    /// The options of a batch read, and where it ends.
    pub(crate) fn parse_batch(options: &BTreeMap<String, String>) -> Result<(Self, Start)> {
        refuse(options, &STREAM_ONLY, "it is for a streaming read only")?;
        check_names(options, &BATCH, "there is no such option for reading")?;
        let get = getter(options);
        let connection = Connection::parse(&get)?;
        let ending = BATCH_END.parse(&get, &connection.stream)?;
        let read = Self {
            starting: BATCH_START.parse(&get, &connection.stream)?,
            connection,
            fail_on_data_loss: flag(&get, "failOnDataLoss", true)?,
            max_offsets_per_trigger: None,
            max_records_per_fetch: max_records_per_fetch(&get)?,
            value_field: value_field(&get),
        };
        Ok((read, ending))
    }
}

/// The server answers nobody else while it collects a page, so a page is small.
fn max_records_per_fetch<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<usize> {
    let Some(n) = number(get, "maxRecordsPerFetch")? else {
        return Ok(1_000);
    };
    let small = usize::try_from(n).ok().filter(|n| *n <= 100_000);
    small.ok_or_else(|| {
        let reason = "it must be at most 100000";
        invalid("maxRecordsPerFetch", &n.to_string(), reason)
    })
}

fn value_field<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> String {
    get("valueField").unwrap_or("value").to_owned()
}

fn servers<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Vec<Node>> {
    let text = get("servers").unwrap_or_default();
    let node = |address: &str| {
        let (host, port) = split_address(address.trim())
            .filter(|(host, _)| !host.is_empty() && !host.contains(['/', '@']))?;
        Some((host.to_owned(), port))
    };
    // The text isn't shown: a URL with a password in it is a likely mistake.
    text.split(',')
        .map(node)
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| {
            let shown = if text.is_empty() { "" } else { REDACTED };
            invalid(
                "servers",
                shown,
                "it must be `host:port`, or several with commas",
            )
        })
}

fn login<'a>(
    get: &impl Fn(&str) -> Option<&'a str>,
    username: &str,
    password: &str,
) -> Result<Login> {
    let login = Login {
        username: get(username).map(ToOwned::to_owned),
        password: get(password).map(SecretString::new),
    };
    if login.username.is_some() && login.password.is_none() {
        return Err(invalid(password, "", &format!("`{username}` needs it")));
    }
    Ok(login)
}

fn tls<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Option<Tls>> {
    let pem = |option: &str, label: &str| match get(option) {
        Some(text) if !text.contains(label) => Err(invalid(
            option,
            REDACTED,
            "it must be the text of a PEM file, not its path",
        )),
        text => Ok(text),
    };
    let ca = pem("tlsCaCertificate", "-----BEGIN CERTIFICATE-----")?;
    let certificate = pem("tlsClientCertificate", "-----BEGIN CERTIFICATE-----")?;
    let key = pem("tlsClientKey", "PRIVATE KEY-----")?;
    if !flag(get, "tls", true)? {
        let set = [
            ("tlsCaCertificate", ca),
            ("tlsClientCertificate", certificate),
            ("tlsClientKey", key),
        ];
        return match set.iter().find(|(_, text)| text.is_some()) {
            Some((option, _)) => Err(invalid(option, REDACTED, "`tls` is `false`")),
            None => Ok(None),
        };
    }
    let identity = match (certificate, key) {
        (Some(certificate), Some(key)) => Some((certificate.to_owned(), SecretString::new(key))),
        (None, None) => None,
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
    };
    Ok(Some(Tls {
        ca: ca.map(ToOwned::to_owned),
        identity,
    }))
}

fn database<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<i64> {
    let Some(text) = get("database") else {
        return Ok(0);
    };
    let number = text.trim().parse::<i64>().ok().filter(|n| *n >= 0);
    number.ok_or_else(|| invalid("database", text, "it must be a whole number, 0 or more"))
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
    fn parse<'a>(&self, get: &impl Fn(&str) -> Option<&'a str>, stream: &str) -> Result<Start> {
        let offsets = get(self.offsets);
        if let Some(text) = get(self.timestamp) {
            if offsets.is_some() {
                let reason = format!("`{}` is set too; set one of them", self.offsets);
                return Err(invalid(self.timestamp, text, &reason));
            }
            let ms = text.trim().parse::<i64>().ok();
            let ms = ms.and_then(|ms| u64::try_from(ms).ok());
            return ms
                .map(|ms| Start::After(EntryId::before_time(ms)))
                .ok_or_else(|| {
                    invalid(self.timestamp, text, "it must be milliseconds since 1970")
                });
        }
        let default = self.words.first().map_or("", |(word, _)| *word);
        let text = offsets.map_or(default, str::trim);
        if let Some(start) = self.word(text) {
            return Ok(start);
        }
        // `{"key":"1700000000000-0"}`, with this stream's key and no other.
        let start = match serde_json::from_str::<Value>(text) {
            Ok(Value::Object(streams)) if streams.len() == 1 => {
                streams.get(stream).and_then(Value::as_str).and_then(|s| {
                    self.word(s)
                        .or_else(|| Some(Start::After(EntryId::parse(s)?.before())))
                })
            }
            _ => None,
        };
        start.ok_or_else(|| {
            let words: Vec<_> = self.words.iter().map(|(w, _)| format!("`{w}`")).collect();
            let words = words.join(", ");
            let reason = format!(
                "it must be {words} or a JSON object that has the stream's key with {words} or an entry id, as strings"
            );
            invalid(self.offsets, text, &reason)
        })
    }

    fn word(&self, text: &str) -> Option<Start> {
        let mut words = self.words.iter();
        words
            .find(|(word, _)| text.eq_ignore_ascii_case(word))
            .map(|(_, start)| *start)
    }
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

/// The error of a call; what the server wrote goes to the log only.
pub(crate) fn client_error(operation: &str, error: &RedisFailure) -> KrishivError {
    tracing::warn!(operation, detail = error.log_detail(), "Redis: {error}");
    KrishivRedisClientError {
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
mod tests {
    use super::*;

    const PEM: &str = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----";
    const KEY: &str = "-----BEGIN PRIVATE KEY-----\nhunter2\n-----END PRIVATE KEY-----";

    fn options(more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let base = [("servers", "a.example:6379"), ("streamKey", "s")];
        base.iter()
            .chain(more)
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn read(more: &[(&str, &str)]) -> Result<RedisOptions> {
        RedisOptions::parse(&options(more))
    }

    fn refused(more: &[(&str, &str)]) -> String {
        read(more).unwrap_err().to_string()
    }

    fn after(ms: u64, seq: u64) -> Start {
        Start::After(EntryId { ms, seq })
    }

    #[test]
    fn the_defaults_are_safe() {
        let o = read(&[]).unwrap();
        assert_eq!(
            o.connection.client.servers,
            [("a.example".to_owned(), 6379)]
        );
        assert!(o.connection.client.tls.is_some());
        assert!(o.fail_on_data_loss);
        assert_eq!(o.starting, Start::Latest);
        assert_eq!(o.value_field, "value");
        let (batch, end) = RedisOptions::parse_batch(&options(&[])).unwrap();
        assert_eq!((batch.starting, end), (Start::Earliest, Start::Latest));
    }

    #[test]
    fn option_names_ignore_case_and_unknown_ones_are_refused() {
        assert!(
            !read(&[("FAILONDATALOSS", "False")])
                .unwrap()
                .fail_on_data_loss
        );
        let error = refused(&[("passphrase", "hunter2")]);
        assert!(
            error.contains("passphrase") && !error.contains("hunter2"),
            "{error}"
        );
        assert!(refused(&[("endingOffsets", "latest")]).contains("batch read only"));
        let batch = RedisOptions::parse_batch(&options(&[("maxOffsetsPerTrigger", "1")]));
        assert!(
            batch
                .unwrap_err()
                .to_string()
                .contains("streaming read only")
        );
        assert!(refused(&[("maxLength", "5")]).contains("maxLength"));
        assert!(SinkOptions::parse(&options(&[("startingOffsets", "latest")])).is_err());
    }

    #[test]
    fn a_start_is_the_first_entry_to_read() {
        let start = |name, text| read(&[(name, text)]).unwrap().starting;
        assert_eq!(start("startingOffsets", "Earliest"), Start::Earliest);
        assert_eq!(start("startingOffsets", r#"{"s":"latest"}"#), Start::Latest);
        assert_eq!(start("startingOffsets", r#"{"s":"5-3"}"#), after(5, 2));
        assert_eq!(
            start("startingOffsets", r#"{"s":"5-0"}"#),
            after(4, u64::MAX)
        );
        assert_eq!(start("startingTimestamp", "7"), after(6, u64::MAX));
        assert_eq!(start("startingTimestamp", "0"), after(0, 0));
    }

    #[test]
    fn starts_that_name_no_place_are_refused() {
        for text in [
            "",
            "5-3",
            "{}",
            r#"{"t":"5-3"}"#,
            r#"{"s":5}"#,
            r#"{"s":"x"}"#,
        ] {
            assert!(read(&[("startingOffsets", text)]).is_err(), "{text}");
        }
        assert!(read(&[("startingOffsets", r#"{"s":"5-3","t":"5-3"}"#)]).is_err());
        assert!(read(&[("startingTimestamp", "-1")]).is_err());
        let both = [("startingOffsets", "latest"), ("startingTimestamp", "1")];
        assert!(refused(&both).contains("set one of them"));
        let batch = RedisOptions::parse_batch(&options(&[("startingOffsets", "latest")]));
        assert!(batch.is_err());
    }

    #[test]
    fn servers_need_a_host_and_a_port() {
        let o = read(&[("servers", "a:1, [::1]:2")]).unwrap();
        let expected = [("a".to_owned(), 1), ("::1".to_owned(), 2)];
        assert_eq!(o.connection.client.servers, expected);
        for text in [
            "",
            "a",
            "a:1,",
            "a:0",
            "[::1:2",
            "::1]:2",
            "rediss://u:hunter2@a:1",
        ] {
            let error = refused(&[("servers", text)]);
            assert!(!error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn tls_options_go_together() {
        let certificate = ("tlsClientCertificate", PEM);
        let o = read(&[
            ("tlsCaCertificate", PEM),
            certificate,
            ("tlsClientKey", KEY),
        ])
        .unwrap();
        let tls = o.connection.client.tls.unwrap();
        assert!(tls.ca.is_some() && tls.identity.is_some());
        assert!(refused(&[certificate]).contains("tlsClientKey"));
        assert!(refused(&[("tlsClientKey", KEY)]).contains("tlsClientCertificate"));
        assert!(refused(&[("tlsCaCertificate", "/etc/ca.pem")]).contains("not its path"));
        assert!(refused(&[("tls", "false"), ("tlsCaCertificate", PEM)]).contains("`false`"));
        let plain = read(&[("tls", "false")]).unwrap();
        assert!(plain.connection.client.tls.is_none());
    }

    #[test]
    fn logins_are_complete_and_never_shown() {
        assert!(refused(&[("username", "u")]).contains("needs it"));
        assert!(refused(&[("sentinelPassword", "hunter2")]).contains("sentinelMaster"));
        let o = read(&[
            ("username", "u"),
            ("password", "hunter2"),
            ("sentinelMaster", "m"),
            ("sentinelPassword", "hunter2"),
            ("tlsClientCertificate", PEM),
            ("tlsClientKey", KEY),
        ]);
        let shown = format!("{:?}", o.unwrap());
        assert!(!shown.contains("hunter2"), "{shown}");
        let error = refused(&[("tls", "false"), ("tlsClientKey", KEY)]);
        assert!(!error.contains("hunter2"), "{error}");
    }

    #[test]
    fn numbers_are_checked() {
        for (name, text) in [
            ("database", "-1"),
            ("maxOffsetsPerTrigger", "0"),
            ("maxRecordsPerFetch", "100001"),
            ("requestTimeoutMs", "86400001"),
        ] {
            assert!(refused(&[(name, text)]).contains(name));
        }
        let sink = SinkOptions::parse(&options(&[("maxLength", "9")])).unwrap();
        assert_eq!(sink.max_length, Some(9));
        assert_eq!(sink.delivery_timeout, Duration::from_secs(120));
    }
}
