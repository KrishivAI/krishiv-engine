// SPDX-License-Identifier: Apache-2.0
//! Reads a `jdbc:postgresql:` URL the way pgjdbc's `Driver.parseURL` does (design 4.4).

use std::collections::BTreeMap;

const PREFIX: &str = "jdbc:postgresql:";
const HOST: &str = "PGHOST";
const PORT: &str = "PGPORT";
const DBNAME: &str = "PGDBNAME";

/// Connection properties under pgjdbc's names, which are matched as written.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Properties(BTreeMap<String, String>);

impl Properties {
    /// The value of a property.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// All properties in name order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    fn set(&mut self, name: &str, value: impl Into<String>) {
        self.0.insert(name.to_owned(), value.into());
    }
}

// Names only: a value can be the password.
impl std::fmt::Debug for Properties {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl FromIterator<(String, String)> for Properties {
    fn from_iter<I: IntoIterator<Item = (String, String)>>(entries: I) -> Self {
        Self(entries.into_iter().collect())
    }
}

/// Why pgjdbc would not take a URL. Neither message repeats the URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UrlError {
    /// `parseURL` answers `null`, which Spark reports as `No suitable driver`.
    #[error("No suitable driver")]
    NotAccepted,
    /// The address list is only commas, on which pgjdbc throws.
    #[error("String index out of range: -1")]
    EmptyAddressList,
}

/// How the connection is encrypted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SslMode {
    /// Never.
    Disable,
    /// Only if the server insists.
    Allow,
    /// If the server offers it.
    Prefer,
    /// Always, without checking the certificate.
    Require,
    /// Always, checking the certificate's issuer.
    VerifyCa,
    /// Always, checking the issuer and the host name.
    VerifyFull,
}

/// The properties a connection is made with: defaults, under `given` (the options Spark hands the
/// driver), under what the URL sets. `os_user` is the process user.
///
/// # Errors
/// [`UrlError`] when pgjdbc would not take the URL.
pub fn resolve(url: &str, given: &Properties, os_user: &str) -> Result<Properties, UrlError> {
    let from_url = parse(url)?;
    let mut all = Properties::default();
    all.set(HOST, "localhost");
    all.set(PORT, "5432");
    all.set("user", os_user);
    for (name, value) in given.iter().chain(from_url.iter()) {
        all.set(name, value);
    }
    if all.get(DBNAME).is_none() {
        let user = all.get("user").unwrap_or(os_user).to_owned();
        all.set(DBNAME, user);
    }
    Ok(all)
}

/// What the URL itself sets.
fn parse(url: &str) -> Result<Properties, UrlError> {
    let (server, args) = url.split_once('?').unwrap_or((url, ""));
    let server = server.strip_prefix(PREFIX).ok_or(UrlError::NotAccepted)?;
    let mut props = Properties::default();
    if server == "//" || server == "///" {
        // Neither an address nor a database.
    } else if let Some(rest) = server.strip_prefix("//") {
        let (addresses, database) = rest.split_once('/').ok_or(UrlError::NotAccepted)?;
        if database.contains('/') {
            return Err(UrlError::NotAccepted);
        }
        if !rest.ends_with('/') {
            props.set(DBNAME, decode(database)?);
        }
        set_addresses(&mut props, addresses)?;
    } else if server.starts_with('/') {
        return Err(UrlError::NotAccepted);
    } else {
        props.set(DBNAME, decode(server)?);
    }

    for arg in args.split('&').filter(|arg| !arg.is_empty()) {
        let (name, value) = match arg.split_once('=') {
            Some((name, value)) => (name, decode(value)?),
            None => (arg, String::new()),
        };
        let name = [("host", HOST), ("port", PORT), ("dbname", DBNAME)]
            .into_iter()
            .find(|(short, _)| name.eq_ignore_ascii_case(short))
            .map_or(name, |(_, long)| long);
        props.set(name, value);
    }
    check_ports(&props)?;
    Ok(props)
}

/// Splits `host[:port],...` into `PGHOST` and `PGPORT`.
fn set_addresses(props: &mut Properties, addresses: &str) -> Result<(), UrlError> {
    let mut list: Vec<&str> = addresses.split(',').collect();
    // Java's `split` drops trailing empty strings, except from the empty input.
    if !addresses.is_empty() {
        while list.last() == Some(&"") {
            list.pop();
        }
    }
    if list.is_empty() {
        return Err(UrlError::EmptyAddressList);
    }
    let (hosts, ports): (Vec<&str>, Vec<&str>) = list
        .iter()
        .map(|address| match address.rsplit_once(':') {
            // A `]` after the colon means the colon is inside an IPv6 address.
            Some((host, port)) if !port.contains(']') => (host, port),
            _ => (*address, "5432"),
        })
        .unzip();
    let hosts = hosts.join(",");
    props.set(
        HOST,
        if hosts.is_empty() {
            "localhost".to_owned()
        } else {
            hosts
        },
    );
    props.set(PORT, ports.join(","));
    Ok(())
}

/// Every port is a number from 1 to 65535, and there is one for each host.
fn check_ports(props: &Properties) -> Result<(), UrlError> {
    let (host, port) = (props.get(HOST), props.get(PORT));
    if host.is_none() && port.is_none() {
        return Ok(());
    }
    let ports: Vec<&str> = port.unwrap_or("5432").split(',').collect();
    let hosts = host.map_or(1, |host| host.split(',').count());
    // A URL that names only a port says nothing about the number of hosts.
    let counted = host.is_none() || hosts == ports.len();
    if counted && ports.iter().all(|port| is_port(port)) {
        Ok(())
    } else {
        Err(UrlError::NotAccepted)
    }
}

/// Java's `Integer.parseInt`, which takes a `+` and the decimal digits of any script, then 1 to 65535.
fn is_port(text: &str) -> bool {
    let digits = text.strip_prefix('+').unwrap_or(text);
    let mut value: u32 = 0;
    for c in digits.chars() {
        let Some(digit) = crate::java::digit(c) else {
            return false;
        };
        value = value.saturating_mul(10).saturating_add(digit);
    }
    !digits.is_empty() && (1..=65535).contains(&value)
}

/// The text that access to a server's database is granted on: no user, password or option.
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
pub(crate) fn place(scheme: &str, host: &str, port: u16, database: &str) -> String {
    use std::fmt::Write as _;

    let host = host.to_ascii_lowercase();
    let mut place = if host.contains(':') && !host.starts_with('[') {
        format!("{scheme}://[{host}]:{port}/")
    } else {
        format!("{scheme}://{host}:{port}/")
    };
    for byte in database.bytes() {
        // Escaped, so that a database's name cannot pass for another path.
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') {
            place.push(char::from(byte));
        } else {
            // Writing to a string cannot fail.
            let _ = write!(place, "%{byte:02X}");
        }
    }
    place
}

/// Whether `host` can stand in the text that access is checked on.
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
pub(crate) fn is_plain_host(host: &str) -> bool {
    !host.is_empty()
        && !host
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || "/?#@%\\".contains(c))
}

/// Java's `URLDecoder` over UTF-8: `+` is a space and a broken escape fails.
pub(crate) fn decode(text: &str) -> Result<String, UrlError> {
    let mut out = Vec::with_capacity(text.len());
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        match byte {
            b'+' => out.push(b' '),
            b'%' => {
                let (Some(high), Some(low)) = (bytes.next(), bytes.next()) else {
                    return Err(UrlError::NotAccepted);
                };
                let low = char::from(low).to_digit(16);
                // `parseInt` also reads `+5` as 5.
                let high = if high == b'+' {
                    Some(0)
                } else {
                    char::from(high).to_digit(16)
                };
                let value = high.zip(low).map(|(high, low)| high * 16 + low);
                let value = value.and_then(|value| u8::try_from(value).ok());
                out.push(value.ok_or(UrlError::NotAccepted)?);
            }
            other => out.push(other),
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// An `sslmode` that names no mode. It does not hold the value: a password can end up there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("Invalid sslmode value")]
pub struct UnknownSslMode;

/// The encryption the properties ask for.
///
/// # Errors
/// [`UnknownSslMode`] for a value that is not one of the six.
pub fn ssl_mode(props: &Properties) -> Result<SslMode, UnknownSslMode> {
    let Some(mode) = props.get("sslmode") else {
        let on = props
            .get("ssl")
            .is_some_and(|ssl| ssl.is_empty() || ssl.eq_ignore_ascii_case("true"));
        return Ok(if on {
            SslMode::VerifyFull
        } else {
            SslMode::Prefer
        });
    };
    [
        ("disable", SslMode::Disable),
        ("allow", SslMode::Allow),
        ("prefer", SslMode::Prefer),
        ("require", SslMode::Require),
        ("verify-ca", SslMode::VerifyCa),
        ("verify-full", SslMode::VerifyFull),
    ]
    .into_iter()
    .find(|(name, _)| mode.eq_ignore_ascii_case(name))
    .map(|(_, value)| value)
    .ok_or(UnknownSslMode)
}

/// The first property, if any, that asks for something this reader does not do and must not ignore.
#[must_use]
pub fn unsupported(props: &Properties) -> Option<&str> {
    props.iter().find_map(|(name, value)| {
        let refused = match name {
            "service"
            | "sslcert"
            | "sslkey"
            | "sslhostnameverifier"
            | "socketFactory"
            | "authenticationPluginClassName"
            | "localSocketAddress"
            | "replication" => true,
            "sslfactory" => value != "org.postgresql.ssl.LibPQFactory",
            "targetServerType" => value != "any",
            "gssEncMode" | "channelBinding" => value.eq_ignore_ascii_case("require"),
            "sslNegotiation" => value.eq_ignore_ascii_case("direct"),
            "convertBooleanToNumeric" => value.eq_ignore_ascii_case("true"),
            _ => false,
        };
        refused.then_some(name)
    })
}

#[cfg(test)]
#[path = "url_tests.rs"]
mod tests;
