// SPDX-License-Identifier: Apache-2.0
//! Where a URL and its options lead: one [`Target`] for each host (design 0.3.3-postgres-reader, 4).

use std::time::Duration;

use crate::connect::Target;
use crate::url::{self, Properties, UnknownSslMode, UrlError};

/// What the caller's session adds to the URL and the options.
#[derive(Debug, Clone)]
pub struct Given<'a> {
    /// The user when neither the URL nor an option names one.
    pub os_user: &'a str,
    /// The process's time zone, which the server session takes.
    pub time_zone: &'a str,
    /// The largest message taken from the server.
    pub max_message: usize,
    /// The time the whole connect may take.
    pub timeout: Duration,
}

/// The servers a URL names, in the order they are tried.
#[derive(Debug, Clone)]
pub struct Targets {
    /// One for each host, with no root certificates yet. Those this machine trusts count, unless
    /// [`Self::root_file`] names others.
    pub targets: Vec<Target>,
    /// The `sslrootcert` file, which the caller reads once it may.
    pub root_file: Option<String>,
}

/// A URL or options that name no server to connect to. No variant holds a value, which can be a password.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TargetError {
    /// pgjdbc would not take the URL.
    #[error(transparent)]
    Url(#[from] UrlError),
    /// `sslmode` names no mode.
    #[error(transparent)]
    SslMode(#[from] UnknownSslMode),
    /// A property asks for something the reader does not do.
    #[error("the Postgres reader does not support this value of the property `{0}`")]
    Unsupported(&'static str),
}

/// The targets of `url` with the options `given`.
///
/// # Errors
/// [`TargetError`].
pub fn targets(url: &str, given: &Properties, session: &Given<'_>) -> Result<Targets, TargetError> {
    let props = url::resolve(url, given, session.os_user)?;
    if let Some(name) = url::unsupported(&props) {
        // The name is one of a fixed list; it is matched again so the error holds no caller's text.
        return Err(TargetError::Unsupported(refused_name(name)));
    }
    let ssl_mode = url::ssl_mode(&props)?;
    let root_file = props.get("sslrootcert").map(str::to_owned);
    let mut settings = Vec::new();
    if let Some(options) = props.get("options") {
        settings = server_options(options).ok_or(TargetError::Unsupported("options"))?;
    }
    let mut set = |name: &str, value: &str| settings.push((name.to_owned(), value.to_owned()));
    if let Some(schema) = props.get("currentSchema") {
        set("search_path", schema);
    }
    if let Some(name) = props.get("ApplicationName") {
        set("application_name", name);
    }
    if props
        .get("readOnly")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    {
        set("default_transaction_read_only", "on");
    }
    // Last, so that the caller's `options` cannot undo what the decoders and the pushed filters rely on.
    set("client_encoding", "UTF8");
    set("DateStyle", "ISO");
    set("TimeZone", session.time_zone);
    set("standard_conforming_strings", "on");

    let user = props.get("user").unwrap_or(session.os_user);
    let mut ports = props.get("PGPORT").unwrap_or("5432").split(',');
    let mut port = 5432;
    let mut targets = Vec::new();
    for host in props.get("PGHOST").unwrap_or("localhost").split(',') {
        if let Some(next) = ports.next() {
            port = next.parse().map_err(|_| UrlError::NotAccepted)?;
        }
        let bare = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
        targets.push(Target {
            host: bare.unwrap_or(host).to_owned(),
            port,
            database: props
                .get("PGDBNAME")
                .filter(|d| !d.is_empty())
                .map(str::to_owned),
            user: user.to_owned(),
            password: props.get("password").map(str::to_owned),
            settings: settings.clone(),
            ssl_mode,
            roots: Vec::new(),
            system_roots: root_file.is_none(),
            scram_only: false,
            max_message: session.max_message,
            timeout: session.timeout,
        });
    }
    Ok(Targets { targets, root_file })
}

fn refused_name(name: &str) -> &'static str {
    [
        "service",
        "sslfactory",
        "sslcert",
        "sslkey",
        "sslhostnameverifier",
        "socketFactory",
        "authenticationPluginClassName",
        "localSocketAddress",
        "replication",
        "targetServerType",
        "gssEncMode",
        "channelBinding",
        "sslNegotiation",
        "convertBooleanToNumeric",
    ]
    .into_iter()
    .find(|known| *known == name)
    .unwrap_or("unknown")
}

/// The `name=value` settings of a server `options` string (`-c name=value`, `-cname=value`,
/// `--name=value`), or `None` for any other switch.
fn server_options(text: &str) -> Option<Vec<(String, String)>> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        match character {
            '\\' => word.extend(characters.next()),
            // C's `isspace`, as the server splits.
            ' ' | '\t'..='\r' => words.push(std::mem::take(&mut word)),
            other => word.push(other),
        }
    }
    words.push(word);
    let mut words = words.into_iter().filter(|word| !word.is_empty());
    let mut settings = Vec::new();
    while let Some(word) = words.next() {
        let setting = if word == "-c" {
            words.next()?
        } else {
            let rest = word.strip_prefix("-c").or_else(|| word.strip_prefix("--"));
            rest?.to_owned()
        };
        let (name, value) = setting.split_once('=')?;
        // The server reads `-` in a switch's name as `_`.
        settings.push((name.replace('-', "_"), value.to_owned()));
    }
    Some(settings)
}

#[cfg(test)]
#[path = "target_tests.rs"]
mod tests;
