// SPDX-License-Identifier: Apache-2.0
//! Reads a `jdbc:mysql:` URL and the options Spark hands the driver, as MySQL Connector/J 9 does.
//!
//! Connector/J lets the options win over the URL's query, matches property names without regard to
//! case, and ignores names it does not know. A property that changes what is read, written or
//! trusted and that this reader does not follow is refused by name.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::url::{Properties, decode};

const PREFIX: &str = "jdbc:mysql:";

/// Properties that change the outcome and that are not followed.
const REFUSED: &[&str] = &[
    "authenticationPlugins",
    "autoGenerateTestcaseScript",
    "characterEncoding",
    "clientCertificateKeyStoreUrl",
    "connectionCollation",
    "connectionLifecycleInterceptors",
    "createDatabaseIfNotExist",
    "defaultAuthenticationPlugin",
    "disabledAuthenticationPlugins",
    "dnsSrv",
    "forceConnectionTimeZoneToSession",
    "initSQL",
    "passwordCharacterEncoding",
    "preserveInstants",
    "propertiesTransform",
    "queryInterceptors",
    "sendFractionalSeconds",
    "sendFractionalSecondsForTime",
    "serverRSAPublicKeyFile",
    "sessionVariables",
    "socketFactory",
    "socksProxyHost",
    "tlsCiphersuites",
    "tlsVersions",
    "trustCertificateKeyStoreUrl",
    "useConfigs",
];

/// Values of refused properties that say what happens anyway.
const HARMLESS: &[(&str, &[&str])] = &[
    ("characterEncoding", &["utf8", "utf-8", "utf8mb4"]),
    ("createDatabaseIfNotExist", &["false", "no"]),
    ("dnsSrv", &["false", "no"]),
    ("forceConnectionTimeZoneToSession", &["false", "no"]),
    ("passwordCharacterEncoding", &["utf8", "utf-8"]),
    ("preserveInstants", &["true", "yes"]),
    ("sendFractionalSeconds", &["true", "yes"]),
    ("sendFractionalSecondsForTime", &["true", "yes"]),
];

/// Why a URL or an option is not taken. No message holds a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UrlError {
    /// Not a `jdbc:mysql:` URL, on which Spark reports that no driver fits.
    #[error("No suitable driver")]
    NotAccepted,
    /// The URL does not parse.
    #[error("the MySQL URL is malformed")]
    Malformed,
    /// More than one host, or a form that chooses among hosts.
    #[error("a MySQL URL with a list of hosts or a key-value address")]
    Hosts,
    /// A property that is not followed.
    #[error("the MySQL connection property {0}")]
    Unsupported(&'static str),
    /// A property whose value does not parse.
    #[error("the value of the MySQL connection property {0} is not valid")]
    Invalid(&'static str),
    /// Without TLS the server could be anyone, and would be handed the password.
    #[error(
        "a MySQL password without TLS: set sslMode to PREFERRED or stricter, or accept that the \
         password can be read on the way with allowPublicKeyRetrieval=true"
    )]
    PlainPassword,
}

/// How the connection is encrypted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SslMode {
    /// Never.
    Disabled,
    /// Always, without checking the certificate.
    ///
    /// Connector/J's `PREFERRED` falls back to plain text when the server offers no TLS, which
    /// anyone on the way can bring about; here that connection fails.
    Unchecked,
    /// Always, checking the certificate's issuer.
    VerifyCa,
    /// Always, checking the issuer and the host name.
    VerifyIdentity,
}

/// The server a URL and its options name.
#[derive(Clone, PartialEq, Eq)]
pub struct Target {
    /// Host name or address, an IPv6 address without its brackets.
    pub host: String,
    /// TCP port.
    pub port: u16,
    /// The database statements run in.
    pub database: Option<String>,
    /// User to sign in as.
    pub user: String,
    /// The password.
    pub password: Option<String>,
    /// How the connection is encrypted.
    pub ssl_mode: SslMode,
    /// Whether the session is set to refuse values that do not fit a column.
    pub strict: bool,
    /// Bound on connecting, if one is given.
    pub connect_timeout: Option<Duration>,
    /// Bound on the wait for an answer, if one is given.
    pub socket_timeout: Option<Duration>,
}

// Without the password, and without the user it belongs to.
impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Target")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("ssl_mode", &self.ssl_mode)
            .finish_non_exhaustive()
    }
}

impl Target {
    /// The name access is granted on: no user, password or option is in it.
    #[must_use]
    pub fn place(&self) -> String {
        crate::url::place(
            "mysql",
            &self.host,
            self.port,
            self.database.as_deref().unwrap_or_default(),
        )
    }
}

/// The server that `url` names, under the options `given`.
///
/// # Errors
/// [`UrlError`] when Connector/J would not take the URL, or for a form that is not followed.
pub fn resolve(url: &str, given: &Properties) -> Result<Target, UrlError> {
    let parts = Parts::of(url)?;
    let mut props = parts.query;
    for (name, value) in given.iter() {
        props.insert(name.to_ascii_lowercase(), value.to_owned());
    }
    refuse(&props)?;

    let text = |name: &str| props.get(name).filter(|value| !value.is_empty()).cloned();
    let host = parts
        .host
        .or_else(|| text("host"))
        .unwrap_or_else(|| "localhost".to_owned());
    let port = match parts.port.or_else(|| text("port")) {
        None => 3306,
        Some(port) => crate::java::long(&port)
            .and_then(|port| u16::try_from(port).ok())
            .filter(|port| *port > 0)
            .ok_or(UrlError::Invalid("port"))?,
    };
    let password = parts.password.or_else(|| props.get("password").cloned());
    let ssl_mode = ssl_mode(&props)?;
    if ssl_mode == SslMode::Disabled
        && password.as_ref().is_some_and(|text| !text.is_empty())
        && !flag(&props, "allowPublicKeyRetrieval", false)?
    {
        return Err(UrlError::PlainPassword);
    }
    Ok(Target {
        host: host_name(&host)?,
        port,
        database: text("dbname").or(parts.database),
        user: parts.user.or_else(|| text("user")).unwrap_or_default(),
        password,
        ssl_mode,
        strict: flag(&props, "jdbcCompliantTruncation", true)?,
        connect_timeout: millis(&props, "connectTimeout")?,
        socket_timeout: millis(&props, "socketTimeout")?,
    })
}

fn refuse(props: &BTreeMap<String, String>) -> Result<(), UrlError> {
    for name in REFUSED {
        let Some(value) = props.get(&name.to_ascii_lowercase()) else {
            continue;
        };
        let harmless = HARMLESS
            .iter()
            .filter(|(known, _)| known == name)
            .any(|(_, values)| values.iter().any(|known| known.eq_ignore_ascii_case(value)));
        if !harmless && !value.is_empty() {
            return Err(UrlError::Unsupported(name));
        }
    }
    // The session's zone is what Connector/J uses without this property.
    for name in ["connectiontimezone", "servertimezone"] {
        if props
            .get(name)
            .is_some_and(|zone| !zone.is_empty() && !zone.eq_ignore_ascii_case("LOCAL"))
        {
            return Err(UrlError::Unsupported("connectionTimeZone"));
        }
    }
    if props
        .get("protocol")
        .is_some_and(|protocol| !protocol.is_empty() && !protocol.eq_ignore_ascii_case("TCP"))
    {
        return Err(UrlError::Unsupported("protocol"));
    }
    Ok(())
}

/// `sslMode`, or without it the three older switches it replaced.
fn ssl_mode(props: &BTreeMap<String, String>) -> Result<SslMode, UrlError> {
    if let Some(mode) = props.get("sslmode") {
        return match mode.to_ascii_uppercase().as_str() {
            "DISABLED" => Ok(SslMode::Disabled),
            "PREFERRED" | "REQUIRED" => Ok(SslMode::Unchecked),
            "VERIFY_CA" => Ok(SslMode::VerifyCa),
            "VERIFY_IDENTITY" => Ok(SslMode::VerifyIdentity),
            _ => Err(UrlError::Invalid("sslMode")),
        };
    }
    let verify = flag(props, "verifyServerCertificate", false)?;
    let require = flag(props, "requireSSL", false)?;
    if !flag(props, "useSSL", true)? {
        // Asking for a check and for no TLS at once is not guessed at.
        if verify || require {
            return Err(UrlError::Invalid("useSSL"));
        }
        return Ok(SslMode::Disabled);
    }
    Ok(if verify {
        SslMode::VerifyCa
    } else {
        SslMode::Unchecked
    })
}

fn flag(
    props: &BTreeMap<String, String>,
    name: &'static str,
    default: bool,
) -> Result<bool, UrlError> {
    match props.get(&name.to_ascii_lowercase()) {
        None => Ok(default),
        Some(text) => match text.to_ascii_lowercase().as_str() {
            "true" | "yes" => Ok(true),
            "false" | "no" => Ok(false),
            _ => Err(UrlError::Invalid(name)),
        },
    }
}

/// A time in milliseconds, of which 0 is no bound.
fn millis(
    props: &BTreeMap<String, String>,
    name: &'static str,
) -> Result<Option<Duration>, UrlError> {
    let Some(text) = props.get(&name.to_ascii_lowercase()) else {
        return Ok(None);
    };
    let value = crate::java::long(text)
        .and_then(|value| u32::try_from(value).ok())
        .ok_or(UrlError::Invalid(name))?;
    Ok((value > 0).then(|| Duration::from_millis(value.into())))
}

/// The host as it is looked up. It ends up in the text that access is checked on.
fn host_name(host: &str) -> Result<String, UrlError> {
    if host.contains(',') || host.starts_with('(') || host.starts_with("address=") {
        return Err(UrlError::Hosts);
    }
    let bare = match host.strip_prefix('[') {
        Some(rest) => rest
            .strip_suffix(']')
            .filter(|address| address.parse::<std::net::Ipv6Addr>().is_ok())
            .ok_or(UrlError::Hosts)?,
        None => host,
    };
    if !crate::url::is_plain_host(bare) {
        return Err(UrlError::Invalid("host"));
    }
    Ok(bare.to_owned())
}

/// The pieces of a URL, before the options are laid over them.
struct Parts {
    host: Option<String>,
    port: Option<String>,
    user: Option<String>,
    password: Option<String>,
    database: Option<String>,
    query: BTreeMap<String, String>,
}

impl Parts {
    fn of(url: &str) -> Result<Self, UrlError> {
        let Some(rest) = url
            .get(..PREFIX.len())
            .filter(|prefix| prefix.eq_ignore_ascii_case(PREFIX))
            .and_then(|_| url.get(PREFIX.len()..))
        else {
            return Err(UrlError::NotAccepted);
        };
        let rest = rest.trim_start();
        if ["loadbalance:", "replication:"]
            .iter()
            .any(|form| rest.starts_with(form))
        {
            return Err(UrlError::Hosts);
        }
        let rest = rest.split_once('#').map_or(rest, |(before, _)| before);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = match rest.strip_prefix("//") {
            Some(rest) => match rest.find('/') {
                Some(at) => (rest.get(..at), rest.get(at..)),
                None => (Some(rest), None),
            },
            None => (None, Some(rest)),
        };
        let path = path.unwrap_or_default();
        let database = match path.strip_prefix('/') {
            Some(path) => trimmed(path)?,
            None if path.trim().is_empty() => None,
            None => return Err(UrlError::Malformed),
        };

        // A list repeats the part after an `@`, so it is refused before anything is split off.
        let authority = authority.unwrap_or_default();
        if authority.contains([',', '(']) {
            return Err(UrlError::Hosts);
        }
        let (sign_in, address) = match authority.rsplit_once('@') {
            Some((sign_in, address)) => (Some(sign_in), address),
            None => (None, authority),
        };
        let (user, password) = match sign_in.map(|text| text.split_once(':').unwrap_or((text, "")))
        {
            Some((user, password)) => (trimmed(user)?, trimmed(password)?),
            None => (None, None),
        };
        // The colons of an IPv6 address are inside its brackets.
        let after = address.rfind(']').map_or(0, |at| at + 1);
        let port_at = address
            .get(after..)
            .and_then(|tail| tail.find(':'))
            .map(|at| after + at);
        let (host, port) = match port_at {
            Some(at) => (address.get(..at), address.get(at + 1..)),
            None => (Some(address), None),
        };
        Ok(Self {
            host: trimmed(host.unwrap_or_default())?,
            port: trimmed(port.unwrap_or_default())?,
            user,
            password,
            database,
            query: query_properties(query)?,
        })
    }
}

/// Decoded and trimmed text, or nothing if it is empty.
fn trimmed(text: &str) -> Result<Option<String>, UrlError> {
    let text = decode(text).map_err(|_| UrlError::Malformed)?;
    let text = text.trim();
    Ok((!text.is_empty()).then(|| text.to_owned()))
}

fn query_properties(query: &str) -> Result<BTreeMap<String, String>, UrlError> {
    let mut props = BTreeMap::new();
    for pair in query.split('&') {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let name = trimmed(name)?;
        let Some(name) = name else {
            if value.is_empty() {
                continue;
            }
            return Err(UrlError::Malformed);
        };
        props.insert(
            name.to_ascii_lowercase(),
            trimmed(value)?.unwrap_or_default(),
        );
    }
    Ok(props)
}

#[cfg(test)]
#[path = "url_tests.rs"]
mod tests;
