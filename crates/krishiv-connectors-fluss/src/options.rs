// SPDX-License-Identifier: Apache-2.0
//! The options of `format("fluss")` for reading and for writing, and the errors of both.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivFlussClientError, KrishivInvalidFormatOptionValue,
};
use krishiv_common::secret::{REDACTED, SecretString};
use krishiv_exec::Result;
use serde_json::Value;

use crate::client::Settings;
use crate::connect::{Login, Tls, bootstrap};
use crate::error::FlussError;
use crate::proto::TablePath;

/// The name of the format.
pub(crate) const FORMAT: &str = "fluss";

const CONNECTION: [&str; 8] = [
    "bootstrapServers",
    "username",
    "password",
    "tls",
    "tlsCaCertificate",
    "tlsClientCertificate",
    "tlsClientKey",
    "requestTimeoutMs",
];
const READING: [&str; 5] = [
    "table",
    "startingOffsets",
    "startingTimestamp",
    "failOnDataLoss",
    "maxOffsetsPerTrigger",
];
const BATCH: [&str; 6] = [
    "table",
    "startingOffsets",
    "startingTimestamp",
    "endingOffsets",
    "endingTimestamp",
    "failOnDataLoss",
];
const STREAM_ONLY: [&str; 1] = ["maxOffsetsPerTrigger"];
const BATCH_ONLY: [&str; 2] = ["endingOffsets", "endingTimestamp"];
const WRITING: [&str; 1] = ["table"];
const SECRET: [&str; 2] = ["password", "tlsClientKey"];

/// A place in the log of a bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Start {
    Earliest,
    Latest,
    /// The first record at or after this time, in milliseconds since 1970.
    Time(i64),
    At(i64),
}

/// Where a read begins or ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Starting {
    All(Start),
    /// By bucket: `<bucket>`, or `<partition>/<bucket>` in a partitioned table. The source checks
    /// that the table has them.
    Splits(BTreeMap<String, Start>),
}

/// The options for reading.
#[derive(Debug, Clone)]
pub(crate) struct FlussOptions {
    pub(crate) connection: Settings,
    pub(crate) table: TablePath,
    pub(crate) starting: Starting,
    pub(crate) fail_on_data_loss: bool,
    pub(crate) max_offsets_per_trigger: Option<u64>,
}

/// The options for writing.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    pub(crate) connection: Settings,
    pub(crate) table: TablePath,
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
            table: table(&get)?,
        })
    }
}

impl FlussOptions {
    /// The options of a streaming read.
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        refuse(options, &BATCH_ONLY, "it is for a batch read only")?;
        check_names(options, &READING, "there is no such option for reading")?;
        Self::reading(&getter(options), &STREAM_START)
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
            table: table(get)?,
            starting: start.parse(get)?,
            fail_on_data_loss: flag(get, "failOnDataLoss", true)?,
            max_offsets_per_trigger: number(get, "maxOffsetsPerTrigger")?,
        })
    }
}

/// The options that say how to reach the servers.
fn connection<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Settings> {
    const SERVERS: &str = "bootstrapServers";
    const FILES: [&str; 3] = ["tlsCaCertificate", "tlsClientCertificate", "tlsClientKey"];
    let text = get(SERVERS).ok_or_else(|| invalid(SERVERS, "", "it is required"))?;
    // Somebody may have put a password into it.
    let servers = bootstrap(text).ok_or_else(|| {
        let reason = "it must be `host:port`; commas part several servers";
        invalid(SERVERS, REDACTED, reason)
    })?;
    let tls = flag(get, "tls", true)?;
    if let Some(name) = FILES.iter().find(|name| !tls && get(name).is_some()) {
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
    let login = match (get("username"), get("password")) {
        (Some(username), Some(password)) => Login::Plain {
            username: username.to_owned(),
            password: SecretString::new(password),
        },
        (Some(_), None) => return Err(invalid("password", "", "`username` needs it")),
        (None, Some(_)) => return Err(invalid("username", "", "`password` needs it")),
        (None, None) if identity.is_some() => Login::Certificate,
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

/// The option `table`.
fn table<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<TablePath> {
    let text = get("table").ok_or_else(|| invalid("table", "", "it is required"))?;
    let name = |part: &str| {
        !part.is_empty()
            && !part.contains(|c: char| c == '.' || c.is_whitespace() || c.is_control())
    };
    match text.split_once('.') {
        Some((database, table)) if name(database) && name(table) => Ok(TablePath {
            database_name: database.to_owned(),
            table_name: table.to_owned(),
        }),
        _ => Err(invalid("table", text, "it must be `database.table`")),
    }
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
                "it must be {words} or a JSON object of buckets, each with {words} or an offset"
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
                    .and_then(|s| self.word(s).or_else(|| offset(s)));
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

/// An offset is digits only.
fn offset(text: &str) -> Option<Start> {
    let digits = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    digits.then(|| text.parse().ok()).flatten().map(Start::At)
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
pub(crate) fn client_error(operation: &str, error: &FlussError) -> KrishivError {
    tracing::warn!(operation, detail = error.log_detail(), "Fluss: {error}");
    KrishivFlussClientError {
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
