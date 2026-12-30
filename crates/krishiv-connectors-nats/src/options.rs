// SPDX-License-Identifier: Apache-2.0
//! The options of `format("nats")` for reading and for writing, and the errors of both.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivNatsClientError,
};
use krishiv_common::secret::{REDACTED, SecretString};
use krishiv_exec::Result;
use serde_json::Value;

use crate::client::{Login, Node, Settings, Tls, split_address};
use crate::error::NatsFailure;

/// The format's name.
pub(crate) const FORMAT: &str = "nats";

/// Options of the connection, for reading and writing.
const CONNECTION: [&str; 11] = [
    "servers",
    "stream",
    "domain",
    "username",
    "password",
    "token",
    "tls",
    "tlsCaCertificate",
    "tlsClientCertificate",
    "tlsClientKey",
    "requestTimeoutMs",
];

/// Options for reading only.
const READING: [&str; 7] = [
    "includeHeaders",
    "subjects",
    "startingOffsets",
    "startingTimestamp",
    "failOnDataLoss",
    "maxOffsetsPerTrigger",
    "maxRecordsPerFetch",
];

/// Options for a batch read.
const BATCH: [&str; 8] = [
    "includeHeaders",
    "subjects",
    "startingOffsets",
    "startingTimestamp",
    "endingOffsets",
    "endingTimestamp",
    "failOnDataLoss",
    "maxRecordsPerFetch",
];

const STREAM_ONLY: [&str; 1] = ["maxOffsetsPerTrigger"];

const BATCH_ONLY: [&str; 2] = ["endingOffsets", "endingTimestamp"];

/// Options for writing only.
const WRITING: [&str; 2] = ["subject", "deliveryTimeoutMs"];

/// Logins that sign with an NKey. The library's signing code has an open advisory (RUSTSEC-2026-0620).
const SIGNED_LOGINS: [&str; 2] = ["nkeySeed", "credentials"];

/// Options whose values never reach an error message.
const SECRET: [&str; 5] = [
    "password",
    "token",
    "nkeySeed",
    "credentials",
    "tlsClientKey",
];

/// Where a query begins, or where a batch read ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    Earliest,
    Latest,
    /// At this sequence number: the first message to read, or the first one that a batch read leaves out.
    At(u64),
    /// At the first message stored at this time or later, in milliseconds since 1970.
    Time(i64),
}

/// The options for reading, checked.
#[derive(Debug, Clone)]
pub(crate) struct NatsOptions {
    pub(crate) client: Settings,
    pub(crate) stream: String,
    /// Reads only messages of these subjects; all of them when empty.
    pub(crate) subjects: Vec<String>,
    pub(crate) starting: Start,
    pub(crate) fail_on_data_loss: bool,
    pub(crate) max_offsets_per_trigger: Option<u64>,
    pub(crate) max_records_per_fetch: usize,
    pub(crate) include_headers: bool,
}

/// The options for writing, checked.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    pub(crate) client: Settings,
    /// The stream that must take the messages, if one is named.
    pub(crate) stream: Option<String>,
    /// The subject of rows that name none.
    pub(crate) subject: Option<String>,
    /// How long the messages of one flush are tried.
    pub(crate) delivery_timeout: Duration,
}

/// Refuses an option that is neither the connection's nor in `own`.
fn check_names(options: &BTreeMap<String, String>, own: &[&str], reason: &str) -> Result<()> {
    let known = |name: &str| {
        let mut all = CONNECTION.iter().chain(own);
        all.any(|k| k.eq_ignore_ascii_case(name))
    };
    let signed = |name: &str| SIGNED_LOGINS.iter().any(|s| s.eq_ignore_ascii_case(name));
    match options.keys().find(|name| !known(name)) {
        Some(name) if signed(name) => {
            let reason = "logins with an NKey are not supported yet; use `username` and `password`, `token` or \
                          `tlsClientCertificate`";
            Err(invalid(name, REDACTED, reason))
        }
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
        let subject = get("subject").map(ToOwned::to_owned);
        if let Some(subject) = subject.as_deref().filter(|s| !is_subject(s, false)) {
            let reason = "it must be a subject without wildcards";
            return Err(invalid("subject", subject, reason));
        }
        Ok(Self {
            client: Settings::parse(&get)?,
            stream: name(&get, "stream")?,
            subject,
            delivery_timeout: timeout(&get, "deliveryTimeoutMs")?
                .unwrap_or(Duration::from_secs(120)),
        })
    }
}

impl Settings {
    fn parse<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Self> {
        Ok(Self {
            servers: servers(get)?,
            login: login(get)?,
            tls: tls(get)?,
            domain: name(get, "domain")?,
            timeout: timeout(get, "requestTimeoutMs")?.unwrap_or(Duration::from_secs(30)),
        })
    }
}

/// The name of a stream or a domain: it becomes one part of a subject.
fn name<'a>(get: &impl Fn(&str) -> Option<&'a str>, option: &str) -> Result<Option<String>> {
    match get(option) {
        Some(text) if text.contains('.') || !is_subject(text, false) => Err(invalid(
            option,
            text,
            "it must be a name without spaces, `.`, `*` and `>`",
        )),
        text => Ok(text.map(ToOwned::to_owned)),
    }
}

/// Whether the server takes this text as a subject, or as a filter with `*` and `>`.
pub(crate) fn is_subject(text: &str, wildcards: bool) -> bool {
    let bad = |c: char| c.is_whitespace() || c.is_control();
    let mut parts = text.split('.').peekable();
    while let Some(part) = parts.next() {
        let wild = part == "*" || (part == ">" && parts.peek().is_none());
        let plain = !part.is_empty() && !part.contains(['*', '>']) && !part.contains(bad);
        if !plain && !(wildcards && wild) {
            return false;
        }
    }
    true
}

fn subjects<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Vec<String>> {
    let Some(text) = get("subjects") else {
        return Ok(Vec::new());
    };
    let subject = |s: &str| is_subject(s, true).then(|| s.to_owned());
    let all: Option<Vec<_>> = text.split(',').map(|s| subject(s.trim())).collect();
    all.ok_or_else(|| {
        let reason =
            "it must be a subject, or several with commas; `*` and `>` stand for whole parts";
        invalid("subjects", text, reason)
    })
}

fn stream<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<String> {
    name(get, "stream")?.ok_or_else(|| invalid("stream", "", "it is required"))
}

impl NatsOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        refuse(options, &BATCH_ONLY, "it is for a batch read only")?;
        check_names(options, &READING, "there is no such option for reading")?;
        let get = getter(options);
        let stream = stream(&get)?;
        Ok(Self {
            starting: STREAM_START.parse(&get, &stream)?,
            client: Settings::parse(&get)?,
            stream,
            subjects: subjects(&get)?,
            fail_on_data_loss: flag(&get, "failOnDataLoss", true)?,
            max_offsets_per_trigger: number(&get, "maxOffsetsPerTrigger")?,
            max_records_per_fetch: max_records_per_fetch(&get)?,
            include_headers: flag(&get, "includeHeaders", false)?,
        })
    }

    /// The options of a batch read, and where it ends.
    pub(crate) fn parse_batch(options: &BTreeMap<String, String>) -> Result<(Self, Start)> {
        refuse(options, &STREAM_ONLY, "it is for a streaming read only")?;
        check_names(options, &BATCH, "there is no such option for reading")?;
        let get = getter(options);
        let stream = stream(&get)?;
        let ending = BATCH_END.parse(&get, &stream)?;
        let read = Self {
            starting: BATCH_START.parse(&get, &stream)?,
            client: Settings::parse(&get)?,
            stream,
            subjects: subjects(&get)?,
            fail_on_data_loss: flag(&get, "failOnDataLoss", true)?,
            max_offsets_per_trigger: None,
            max_records_per_fetch: max_records_per_fetch(&get)?,
            include_headers: flag(&get, "includeHeaders", false)?,
        };
        Ok((read, ending))
    }
}

/// A page is held in memory, so its size has a limit.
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

/// One way to log in, or none.
fn login<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Login> {
    let ways = ["username", "token"];
    let mut set = ways.iter().filter(|way| get(way).is_some());
    if let (Some(first), Some(second)) = (set.next(), set.next()) {
        let reason = format!("`{first}` is set too; set one of them");
        return Err(invalid(second, REDACTED, &reason));
    }
    let secret = |option: &str| get(option).map(SecretString::new);
    match (get("username"), secret("password")) {
        (Some(username), Some(password)) => {
            return Ok(Login::User {
                username: username.to_owned(),
                password,
            });
        }
        (Some(_), None) => return Err(invalid("password", "", "`username` needs it")),
        (None, Some(_)) => return Err(invalid("username", "", "`password` needs it")),
        (None, None) => {}
    }
    let token = secret("token").map(Login::Token);
    Ok(token.unwrap_or(Login::Nobody))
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
            let ms = text.trim().parse::<i64>().ok().filter(|ms| *ms >= 0);
            return ms.map(Start::Time).ok_or_else(|| {
                invalid(self.timestamp, text, "it must be milliseconds since 1970")
            });
        }
        let default = self.words.first().map_or("", |(word, _)| *word);
        let text = offsets.map_or(default, str::trim);
        if let Some(start) = self.word(text) {
            return Ok(start);
        }
        // `{"ORDERS": 123}`, with this stream's name and no other.
        let start = match serde_json::from_str::<Value>(text) {
            Ok(Value::Object(streams)) if streams.len() == 1 => match streams.get(stream) {
                Some(Value::String(word)) => self.word(word),
                Some(Value::Number(n)) => n.as_u64().filter(|n| *n > 0).map(Start::At),
                _ => None,
            },
            _ => None,
        };
        start.ok_or_else(|| {
            let words: Vec<_> = self.words.iter().map(|(w, _)| format!("`{w}`")).collect();
            let words = words.join(", ");
            let reason = format!(
                "it must be {words} or a JSON object that has the stream's name with {words} or a sequence number above 0"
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
pub(crate) fn client_error(operation: &str, error: &NatsFailure) -> KrishivError {
    tracing::warn!(operation, detail = error.log_detail(), "NATS: {error}");
    KrishivNatsClientError {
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
        let base = [("servers", "a.example:4222"), ("stream", "s")];
        base.iter()
            .chain(more)
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn read(more: &[(&str, &str)]) -> Result<NatsOptions> {
        NatsOptions::parse(&options(more))
    }

    fn refused(more: &[(&str, &str)]) -> String {
        read(more).unwrap_err().to_string()
    }

    #[test]
    fn the_defaults_are_safe() {
        let o = read(&[]).unwrap();
        assert_eq!(o.client.servers, [("a.example".to_owned(), 4222)]);
        assert!(o.client.tls.is_some());
        assert!(o.fail_on_data_loss);
        assert_eq!(o.starting, Start::Latest);
        assert!(o.subjects.is_empty() && !o.include_headers);
        let (batch, end) = NatsOptions::parse_batch(&options(&[])).unwrap();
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
        let batch = NatsOptions::parse_batch(&options(&[("maxOffsetsPerTrigger", "1")]));
        assert!(
            batch
                .unwrap_err()
                .to_string()
                .contains("streaming read only")
        );
        assert!(refused(&[("subject", "a")]).contains("subject"));
        assert!(SinkOptions::parse(&options(&[("startingOffsets", "latest")])).is_err());
    }

    #[test]
    fn a_start_is_the_first_entry_to_read() {
        let start = |name, text| read(&[(name, text)]).unwrap().starting;
        assert_eq!(start("startingOffsets", "Earliest"), Start::Earliest);
        assert_eq!(start("startingOffsets", r#"{"s":"latest"}"#), Start::Latest);
        assert_eq!(start("startingOffsets", r#"{"s":5}"#), Start::At(5));
        assert_eq!(start("startingTimestamp", "7"), Start::Time(7));
    }

    #[test]
    fn starts_that_name_no_place_are_refused() {
        for text in [
            "",
            "5",
            "{}",
            r#"{"t":5}"#,
            r#"{"s":0}"#,
            r#"{"s":-1}"#,
            r#"{"s":1.5}"#,
            r#"{"s":"x"}"#,
        ] {
            assert!(read(&[("startingOffsets", text)]).is_err(), "{text}");
        }
        assert!(read(&[("startingOffsets", r#"{"s":5,"t":5}"#)]).is_err());
        assert!(read(&[("startingTimestamp", "-1")]).is_err());
        let both = [("startingOffsets", "latest"), ("startingTimestamp", "1")];
        assert!(refused(&both).contains("set one of them"));
        let batch = NatsOptions::parse_batch(&options(&[("startingOffsets", "latest")]));
        assert!(batch.is_err());
    }

    #[test]
    fn servers_need_a_host_and_a_port() {
        let o = read(&[("servers", "a:1, [::1]:2")]).unwrap();
        let expected = [("a".to_owned(), 1), ("::1".to_owned(), 2)];
        assert_eq!(o.client.servers, expected);
        for text in ["", "a", "a:1,", "natss://u:hunter2@a:1"] {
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
        let tls = o.client.tls.unwrap();
        assert!(tls.ca.is_some() && tls.identity.is_some());
        assert!(refused(&[certificate]).contains("tlsClientKey"));
        assert!(refused(&[("tlsClientKey", KEY)]).contains("tlsClientCertificate"));
        assert!(refused(&[("tlsCaCertificate", "/etc/ca.pem")]).contains("not its path"));
        assert!(refused(&[("tls", "false"), ("tlsCaCertificate", PEM)]).contains("`false`"));
        let plain = read(&[("tls", "false")]).unwrap();
        assert!(plain.client.tls.is_none());
    }

    #[test]
    fn logins_are_complete_and_never_shown() {
        assert!(refused(&[("username", "u")]).contains("needs it"));
        assert!(refused(&[("password", "hunter2")]).contains("needs it"));
        let shown = format!("{:?}", read(&[("token", "hunter2")]).unwrap());
        assert!(!shown.contains("hunter2"), "{shown}");
        let error = refused(&[("username", "u"), ("password", "p"), ("token", "hunter2")]);
        assert!(error.contains("set one of them"), "{error}");
        assert!(!error.contains("hunter2"), "{error}");
        for way in ["nkeySeed", "credentials"] {
            let error = refused(&[(way, "hunter2")]);
            assert!(error.contains("not supported yet"), "{error}");
            assert!(!error.contains("hunter2"), "{error}");
        }
        let o = read(&[
            ("username", "u"),
            ("password", "hunter2"),
            ("tlsClientCertificate", PEM),
            ("tlsClientKey", KEY),
        ]);
        let shown = format!("{:?}", o.unwrap());
        assert!(!shown.contains("hunter2"), "{shown}");
        let error = refused(&[("tls", "false"), ("tlsClientKey", KEY)]);
        assert!(!error.contains("hunter2"), "{error}");
    }

    #[test]
    fn names_and_subjects_are_checked() {
        let o = read(&[("subjects", "a.*, b.>")]).unwrap();
        assert_eq!(o.subjects, ["a.*", "b.>"]);
        for text in ["", "a,", "a..b", "a.>.b", "a*", "a b"] {
            assert!(
                refused(&[("subjects", text)]).contains("subjects"),
                "{text}"
            );
        }
        assert!(refused(&[("domain", "a.b")]).contains("domain"));
        let mut without = options(&[]);
        without.remove("stream");
        assert!(NatsOptions::parse(&without).is_err());
        assert!(SinkOptions::parse(&without).unwrap().stream.is_none());
        without.insert("subject".to_owned(), "a.*".to_owned());
        assert!(SinkOptions::parse(&without).is_err());
    }

    #[test]
    fn numbers_are_checked() {
        for (name, text) in [
            ("maxOffsetsPerTrigger", "0"),
            ("maxRecordsPerFetch", "100001"),
            ("requestTimeoutMs", "86400001"),
        ] {
            assert!(refused(&[(name, text)]).contains(name));
        }
        let sink = SinkOptions::parse(&options(&[])).unwrap();
        assert_eq!(sink.delivery_timeout, Duration::from_secs(120));
    }
}
