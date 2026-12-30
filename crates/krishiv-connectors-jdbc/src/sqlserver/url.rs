// SPDX-License-Identifier: Apache-2.0
//! Reads a `jdbc:sqlserver:` URL and the options Spark hands the driver, as Microsoft's JDBC driver
//! 13 does.
//!
//! That driver lets the options win over the URL, matches property names without regard to case, and
//! ignores names it does not know. A property that changes what is written, trusted or signed in as
//! and that this reader does not follow is refused by name.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::url::Properties;

const PREFIX: &str = "jdbc:sqlserver://";

/// The driver's other names of a property, all in lower case.
const SYNONYMS: &[(&str, &str)] = &[
    ("database", "databasename"),
    ("username", "user"),
    ("server", "servername"),
    ("domainname", "domain"),
    ("port", "portnumber"),
];

/// Properties that change the outcome and are not followed, each with the values that are the
/// driver's own default.
const REFUSED: &[(&str, &[&str])] = &[
    ("accessToken", &[]),
    ("accessTokenCallbackClass", &[]),
    ("AADSecurePrincipalId", &[]),
    ("authentication", &["NotSpecified", "SqlPassword"]),
    ("authenticationScheme", &["nativeAuthentication"]),
    ("clientCertificate", &[]),
    ("clientKey", &[]),
    ("columnEncryptionSetting", &["Disabled"]),
    ("concatNullYieldsNull", &["ON"]),
    ("datetimeParameterType", &["datetime2"]),
    ("domain", &[]),
    ("enclaveAttestationProtocol", &[]),
    ("enclaveAttestationUrl", &[]),
    ("failoverPartner", &[]),
    ("fips", &["false"]),
    ("integratedSecurity", &["false"]),
    ("lockTimeout", &["-1"]),
    ("queryTimeout", &["-1", "0"]),
    ("quotedIdentifier", &["ON"]),
    ("replication", &["false"]),
    ("retryExec", &[]),
    ("sendStringParametersAsUnicode", &["true"]),
    ("sendTimeAsDatetime", &["true"]),
    ("serverCertificate", &[]),
    ("socketFactoryClass", &[]),
    ("sslProtocol", &["TLS", "TLSv1.2"]),
    ("trustManagerClass", &[]),
    ("trustStore", &[]),
];

/// Why a URL is not used. No message holds a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UrlError {
    /// The driver takes no such URL, which Spark reports as `No suitable driver`.
    #[error("No suitable driver")]
    NotAccepted,
    /// The text after the prefix is not a server and `name=value;` pairs.
    #[error("The connection string contains a badly formed name or value.")]
    Malformed,
    /// A named instance without a port, whose port only the server's browser service knows.
    #[error("a SQL Server instance name without a port")]
    Instance,
    /// A property that is not followed.
    #[error("the SQL Server connection property {0}")]
    Unsupported(&'static str),
    /// A value the driver would refuse as well.
    #[error("the value of the SQL Server connection property {0} is not valid")]
    Invalid(&'static str),
}

/// What of the connection is encrypted, and how the server's certificate is checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encrypt {
    /// `encrypt=false`: the sign-in alone, with any certificate; all of it when the server asks.
    SignIn,
    /// `trustServerCertificate=true`: everything, with any certificate.
    Unchecked,
    /// Everything, with a certificate that is trusted and names the host.
    Verified,
}

/// A server and how to sign in to it.
#[derive(Clone, PartialEq, Eq)]
pub struct Target {
    /// A name or address; an IPv6 address without brackets.
    pub host: String,
    /// The TCP port.
    pub port: u16,
    /// The database to use, when one is named.
    pub database: Option<String>,
    /// The login's name.
    pub user: String,
    /// The login's password.
    pub password: String,
    /// `encrypt` and `trustServerCertificate`.
    pub encrypt: Encrypt,
    /// The name the certificate must hold in place of `host`.
    pub certificate_host: Option<String>,
    /// What the server lists the session as.
    pub application: String,
    /// `applicationIntent=ReadOnly`.
    pub read_only: bool,
    /// The bound on connecting and signing in.
    pub login_timeout: Duration,
    /// The bound on one answer of the server.
    pub socket_timeout: Option<Duration>,
}

impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Not who signs in, nor with what.
        f.debug_struct("Target")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("encrypt", &self.encrypt)
            .finish_non_exhaustive()
    }
}

impl Target {
    /// The text access is granted on: no user, password or option.
    #[must_use]
    pub fn place(&self) -> String {
        crate::url::place(
            "sqlserver",
            &self.host,
            self.port,
            self.database.as_deref().unwrap_or_default(),
        )
    }
}

/// The server a `url` and the options beside it name.
///
/// # Errors
/// [`UrlError`].
pub fn resolve(url: &str, given: &Properties) -> Result<Target, UrlError> {
    let mut props = parse(url.strip_prefix(PREFIX).ok_or(UrlError::NotAccepted)?)?;
    // The write applies a `queryTimeout` option itself; only one in the `url` is not applied.
    for (name, value) in given.iter() {
        let name = normal(name);
        if name != "querytimeout" {
            props.insert(name, value.to_owned());
        }
    }
    for (name, harmless) in REFUSED {
        if props.get(&name.to_ascii_lowercase()).is_some_and(|value| {
            !value.is_empty()
                && !harmless
                    .iter()
                    .any(|known| known.eq_ignore_ascii_case(value))
        }) {
            return Err(UrlError::Unsupported(name));
        }
    }

    let text = |name: &str| props.get(name).filter(|value| !value.is_empty()).cloned();
    let port = match text("portnumber") {
        // A port wins over an instance's name.
        None if text("instancename").is_some() => return Err(UrlError::Instance),
        None => 1433,
        Some(port) => crate::java::long(&port)
            .and_then(|port| u16::try_from(port).ok())
            .filter(|port| *port > 0)
            .ok_or(UrlError::Invalid("portNumber"))?,
    };
    let login_timeout = match text("logintimeout") {
        None => 30,
        Some(seconds) => crate::java::long(&seconds)
            .and_then(|seconds| u16::try_from(seconds).ok())
            .ok_or(UrlError::Invalid("loginTimeout"))?,
    };
    let socket_timeout = match text("sockettimeout") {
        None => 0,
        Some(millis) => crate::java::long(&millis)
            .and_then(|millis| u32::try_from(millis).ok())
            .ok_or(UrlError::Invalid("socketTimeout"))?,
    };
    let read_only = match text("applicationintent") {
        None => false,
        Some(intent) if intent.eq_ignore_ascii_case("ReadWrite") => false,
        Some(intent) if intent.eq_ignore_ascii_case("ReadOnly") => true,
        Some(_) => return Err(UrlError::Invalid("applicationIntent")),
    };
    Ok(Target {
        host: host_name(&text("servername").unwrap_or_else(|| "localhost".to_owned()))?,
        port,
        database: text("databasename"),
        user: text("user").unwrap_or_default(),
        password: text("password").unwrap_or_default(),
        encrypt: encrypt(&props)?,
        certificate_host: text("hostnameincertificate"),
        application: text("applicationname").unwrap_or_else(|| "Krishiv".to_owned()),
        read_only,
        login_timeout: Duration::from_secs(if login_timeout == 0 {
            30
        } else {
            login_timeout.into()
        }),
        socket_timeout: (socket_timeout > 0).then(|| Duration::from_millis(socket_timeout.into())),
    })
}

fn encrypt(props: &BTreeMap<String, String>) -> Result<Encrypt, UrlError> {
    let trusts_any = match props.get("trustservercertificate").map(String::as_str) {
        None => false,
        Some(value) if value.eq_ignore_ascii_case("true") => true,
        Some(value) if value.eq_ignore_ascii_case("false") => false,
        Some(_) => return Err(UrlError::Invalid("trustServerCertificate")),
    };
    let value = props.get("encrypt").map_or("true", String::as_str);
    match value.to_ascii_lowercase().as_str() {
        "true" | "yes" | "mandatory" if trusts_any => Ok(Encrypt::Unchecked),
        "true" | "yes" | "mandatory" => Ok(Encrypt::Verified),
        "false" | "no" | "optional" => Ok(Encrypt::SignIn),
        "strict" => Err(UrlError::Unsupported("encrypt=strict")),
        _ => Err(UrlError::Invalid("encrypt")),
    }
}

/// The host without the brackets of an IPv6 address.
fn host_name(host: &str) -> Result<String, UrlError> {
    let bracketed = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'));
    let bare = bracketed.unwrap_or(host);
    let valid = match bracketed {
        Some(address) => address.parse::<std::net::Ipv6Addr>().is_ok(),
        None => crate::url::is_plain_host(bare),
    };
    if valid {
        Ok(bare.to_owned())
    } else {
        Err(UrlError::Invalid("serverName"))
    }
}

/// The name a property is kept under.
fn normal(name: &str) -> String {
    let name = name.to_ascii_lowercase();
    SYNONYMS
        .iter()
        .find(|(other, _)| *other == name)
        .map_or(name, |(_, known)| (*known).to_owned())
}

/// The properties of `server[\instance][:port][;name=value]*`.
fn parse(text: &str) -> Result<BTreeMap<String, String>, UrlError> {
    let mut props = BTreeMap::new();
    let (place, mut rest) = text.split_once(';').unwrap_or((text, ""));

    // The colons of a bracketed IPv6 address are its own.
    let address = if place.starts_with('[') {
        place.find(']').ok_or(UrlError::Malformed)? + 1
    } else {
        0
    };
    let end = place[address..]
        .find([':', '\\'])
        .map_or(place.len(), |at| address + at);
    let (server, mut after) = place.split_at(end);
    // Nothing but a port or an instance may follow the closing bracket.
    if address > 0
        && server
            .get(address..)
            .is_some_and(|extra| !extra.trim().is_empty())
    {
        return Err(UrlError::Malformed);
    }
    if server.contains('=') {
        return Err(UrlError::Malformed);
    }
    if !server.trim().is_empty() {
        props.insert("servername".to_owned(), server.trim().to_owned());
    }
    if let Some(named) = after.strip_prefix('\\') {
        let end = named.find(':').unwrap_or(named.len());
        let (instance, port) = named.split_at(end);
        props.insert(
            "instancename".to_owned(),
            instance.trim().to_ascii_lowercase(),
        );
        after = port;
    }
    if let Some(port) = after.strip_prefix(':') {
        props.insert("portnumber".to_owned(), port.trim().to_owned());
    }

    while !rest.is_empty() {
        let end = rest.find(['=', ';']).unwrap_or(rest.len());
        let (name, tail) = rest.split_at(end);
        let name = name.trim();
        let Some(value) = tail.strip_prefix('=') else {
            // Only an empty name may stand without a value.
            if !name.is_empty() {
                return Err(UrlError::Malformed);
            }
            rest = tail.strip_prefix(';').unwrap_or_default();
            continue;
        };
        if name.is_empty() {
            return Err(UrlError::Malformed);
        }
        let (value, tail) = read_value(value)?;
        props.insert(normal(name), value);
        rest = tail;
    }
    Ok(props)
}

/// A property's value at the start of `text`, and what follows its `;`.
fn read_value(text: &str) -> Result<(String, &str), UrlError> {
    let end = text.find([';', '{']).unwrap_or(text.len());
    let (plain, tail) = text.split_at(end);
    let Some(mut escaped) = tail.strip_prefix('{') else {
        return Ok((
            plain.trim().to_owned(),
            tail.strip_prefix(';').unwrap_or_default(),
        ));
    };
    if !plain.trim().is_empty() {
        return Err(UrlError::Malformed);
    }
    let mut value = String::new();
    loop {
        let (part, tail) = escaped.split_once('}').ok_or(UrlError::Malformed)?;
        value.push_str(part);
        if let Some(more) = tail.strip_prefix('}') {
            value.push('}');
            escaped = more;
            continue;
        }
        let (blank, rest) = tail.split_once(';').unwrap_or((tail, ""));
        if !blank.trim().is_empty() {
            return Err(UrlError::Malformed);
        }
        return Ok((value, rest));
    }
}

#[cfg(test)]
#[path = "url_tests.rs"]
mod tests;
