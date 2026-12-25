// SPDX-License-Identifier: Apache-2.0
//! The options of `format("pubsub")` for reading and for writing, and the errors of both.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivPubsubClientError,
};
use krishiv_common::secret::{REDACTED, SecretString};
use krishiv_exec::Result;
use krishiv_stream::inbox::receive::InboxLimits;

use crate::auth::{Login, ServiceKey};
use crate::client::Settings;
use crate::connect::endpoint;
use crate::error::PubsubError;

/// The format's name.
pub(crate) const FORMAT: &str = "pubsub";

const CONNECTION: [&str; 6] = [
    "projectId",
    "endpoint",
    "serviceAccountKey",
    "applicationDefaultCredentials",
    "requestTimeoutMs",
    "reconnectTimeoutMs",
];
const READING: [&str; 6] = [
    "subscription",
    "receivers",
    "includeHeaders",
    "inboxMaxBytes",
    "inboxMaxDelay",
    "inboxMaxBacklogBytes",
];
const WRITING: [&str; 1] = ["topic"];
/// Options of the sources that have positions.
const POSITIONS: [&str; 5] = [
    "startingOffsets",
    "startingTimestamp",
    "endingOffsets",
    "endingTimestamp",
    "maxOffsetsPerTrigger",
];
/// The options whose values never show.
const SECRET: [&str; 1] = ["serviceAccountKey"];

/// A lane holds one connection and one directory; more than this is a mistake.
const MAX_RECEIVERS: usize = 256;

/// Google's service, for every region.
const SERVICE: &str = "https://pubsub.googleapis.com";

/// What `readStream.format("pubsub")` was given.
#[derive(Debug, Clone)]
pub(crate) struct SourceOptions {
    pub(crate) connection: Settings,
    /// The full name, `projects/<project>/subscriptions/<subscription>`.
    pub(crate) subscription: String,
    pub(crate) receivers: u32,
    pub(crate) include_headers: bool,
    pub(crate) limits: InboxLimits,
}

/// What `writeStream.format("pubsub")` was given.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    pub(crate) connection: Settings,
    /// The project of a topic that a row names without one.
    pub(crate) project: Option<String>,
    /// The full name, `projects/<project>/topics/<topic>`. It wins over the column.
    pub(crate) topic: Option<String>,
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
        let connection = connection(&get)?;
        let project = project(&get)?;
        let topic = get("topic")
            .map(|text| named(&get, "topic", text, Kind::Topic))
            .transpose()?;
        Ok(Self {
            connection,
            project,
            topic,
        })
    }
}

impl SourceOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        let reason = "a Pub/Sub subscription has no positions to read from; a stream gets the \
                      messages the subscription still holds";
        refuse(options, &POSITIONS, reason)?;
        check_names(options, &READING, "there is no such option for reading")?;
        let get = getter(options);
        let connection = connection(&get)?;
        let subscription = get("subscription")
            .ok_or_else(|| invalid("subscription", "", "it is required"))
            .and_then(|text| named(&get, "subscription", text, Kind::Subscription))?;
        let defaults = InboxLimits::default();
        Ok(Self {
            connection,
            subscription,
            receivers: bounded(&get, "receivers", MAX_RECEIVERS)?.unwrap_or(1),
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
        })
    }
}

/// What a resource name names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Topic,
    Subscription,
}

impl Kind {
    fn collection(self) -> &'static str {
        match self {
            Self::Topic => "topics",
            Self::Subscription => "subscriptions",
        }
    }
}

fn is_project(text: &str) -> bool {
    let known = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | ':');
    !text.is_empty() && text.len() <= 255 && text.chars().all(known)
}

/// The rule of Google's documentation for the last part of a topic's or subscription's name.
fn is_id(text: &str) -> bool {
    let known = |c: char| c.is_ascii_alphanumeric() || "-_.~+%".contains(c);
    (3..=255).contains(&text.len())
        && text.starts_with(|c: char| c.is_ascii_alphabetic())
        && text.chars().all(known)
}

/// The full name for `text`, which is a full name or, with a project, the last part of one.
pub(crate) fn full_name(text: &str, kind: Kind, project: Option<&str>) -> Option<String> {
    let parts: Vec<&str> = text.split('/').collect();
    let (project, id) = match parts.as_slice() {
        [id] => (project?, *id),
        ["projects", project, collection, id] if *collection == kind.collection() => {
            (*project, *id)
        }
        _ => return None,
    };
    (is_project(project) && is_id(id))
        .then(|| format!("projects/{project}/{}/{id}", kind.collection()))
}

fn project<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Option<String>> {
    const NAME: &str = "projectId";
    match get(NAME) {
        None => Ok(None),
        Some(text) if is_project(text) => Ok(Some(text.to_owned())),
        Some(text) => Err(invalid(
            NAME,
            text,
            "it must be the id of a Google Cloud project",
        )),
    }
}

fn named<'a>(
    get: &impl Fn(&str) -> Option<&'a str>,
    option: &str,
    text: &str,
    kind: Kind,
) -> Result<String> {
    let project = project(get)?;
    full_name(text, kind, project.as_deref()).ok_or_else(|| {
        let collection = kind.collection();
        let reason = format!(
            "it must be `projects/<project>/{collection}/<name>`, or only the name when \
             `projectId` is set"
        );
        invalid(option, text, &reason)
    })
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

/// How to reach the service. Plain text is only for who asks for it with an `http` address.
fn connection<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Settings> {
    const ENDPOINT: &str = "endpoint";
    const KEY: &str = "serviceAccountKey";
    const DEFAULT: &str = "applicationDefaultCredentials";
    let (node, tls) = endpoint(get(ENDPOINT).unwrap_or(SERVICE)).ok_or_else(|| {
        // It could hold a password in a place where none belongs.
        let reason = "it must be `https://host:port`, or `http://host:port` for an emulator";
        invalid(ENDPOINT, REDACTED, reason)
    })?;
    let login = match (get(KEY), flag(get, DEFAULT, false)?) {
        (Some(_), true) => {
            let reason = "`serviceAccountKey` is set too; choose one of the two";
            return Err(invalid(DEFAULT, "true", reason));
        }
        (Some(text), false) => {
            let key = ServiceKey::parse(&SecretString::new(text)).ok_or_else(|| {
                let reason = "it must be the JSON text of a service account's key, with \
                              `client_email`, `private_key_id` and `private_key`";
                invalid(KEY, REDACTED, reason)
            })?;
            Login::ServiceAccount(key)
        }
        (None, true) => Login::ApplicationDefault,
        (None, false) => Login::None,
    };
    match (&login, tls) {
        (Login::None, true) => {
            let reason = "it or `applicationDefaultCredentials` = `true` is required";
            return Err(invalid(KEY, "", reason));
        }
        (Login::ServiceAccount(_), false) => {
            let reason = "the `endpoint` is not encrypted, so no credential is sent to it";
            return Err(invalid(KEY, REDACTED, reason));
        }
        (Login::ApplicationDefault, false) => {
            let reason = "the `endpoint` is not encrypted, so no credential is sent to it";
            return Err(invalid(DEFAULT, "true", reason));
        }
        (Login::None, false) | (_, true) => {}
    }
    Ok(Settings {
        node,
        tls,
        login,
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

/// The error of a call; what the server wrote goes to the log only.
pub(crate) fn client_error(operation: &str, error: &PubsubError) -> KrishivError {
    tracing::warn!(operation, detail = error.log_detail(), "Pub/Sub: {error}");
    KrishivPubsubClientError {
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
