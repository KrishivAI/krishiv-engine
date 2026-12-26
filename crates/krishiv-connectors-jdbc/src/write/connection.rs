// SPDX-License-Identifier: Apache-2.0
//! Connection properties, as [`crate::url::resolve`] gives them, to the [`Target`] a write dials.

use std::time::Duration;

use crate::connect::Target;
use crate::url::{Properties, SslMode, ssl_mode, unsupported};

/// The longest message a server may send on a write's connection. It answers with counts and errors.
const MAX_MESSAGE: usize = 1 << 20;
/// pgjdbc's default `connectTimeout`, in seconds.
const CONNECT_TIMEOUT: u32 = 10;
/// The time for TLS and the sign-in, on top of `connectTimeout`.
const SIGN_IN: Duration = Duration::from_secs(20);
/// The limit when the properties turn pgjdbc's off.
const NO_TIMEOUT: Duration = Duration::from_secs(300);

/// Why the properties give no connection. No message holds a value that can be secret.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PropertyError {
    /// A property that is valid for pgjdbc and that Krishiv does not honour.
    #[error("the JDBC connection property {0}")]
    Unsupported(String),
    /// More than one server in the URL.
    #[error("a JDBC URL with a list of hosts")]
    HostList,
    /// A value pgjdbc does not take either.
    #[error("the JDBC connection property {0} has an invalid value")]
    Invalid(&'static str),
}

/// The file `sslrootcert` names, when the certificate is to be checked.
#[must_use]
pub fn root_file(props: &Properties) -> Option<&str> {
    matches!(ssl_mode(props), Ok(SslMode::VerifyCa | SslMode::VerifyFull))
        .then(|| props.get("sslrootcert"))
        .flatten()
}

/// The server to write to. `roots` is the content of [`root_file`].
///
/// # Errors
/// [`PropertyError`].
pub fn target(props: &Properties, roots: Vec<u8>) -> Result<Target, PropertyError> {
    if let Some(name) = unsupported(props) {
        return Err(PropertyError::Unsupported(name.to_owned()));
    }
    // These change what an insert does, so they are not passed over.
    let changes_writes = |name: &str, value: &str| match name {
        "stringtype" => !value.eq_ignore_ascii_case("varchar"),
        "options" => !value.is_empty(),
        _ => false,
    };
    if let Some((name, _)) = props.iter().find(|(n, v)| changes_writes(n, v)) {
        return Err(PropertyError::Unsupported(name.to_owned()));
    }
    let (host, port) = address(props)?;
    let mut settings = Vec::new();
    if let Some(schemas) = props.get("currentSchema") {
        settings.push(("search_path".to_owned(), schemas.to_owned()));
    }
    if props
        .get("readOnly")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    {
        settings.push(("default_transaction_read_only".to_owned(), "on".to_owned()));
    }
    Ok(Target {
        host: host.to_owned(),
        port,
        database: props.get("PGDBNAME").map(str::to_owned),
        user: props.get("user").unwrap_or_default().to_owned(),
        password: props.get("password").map(str::to_owned),
        settings,
        ssl_mode: ssl_mode(props).map_err(|_| PropertyError::Invalid("sslmode"))?,
        roots,
        scram_only: false,
        max_message: MAX_MESSAGE,
        timeout: timeout(props)?,
    })
}

/// `postgresql://host:port/database`: what access is granted on and messages name. It holds no user,
/// password or other property.
///
/// # Errors
/// [`PropertyError`] for an address that [`target`] refuses.
pub fn place(props: &Properties) -> Result<String, PropertyError> {
    use std::fmt::Write as _;

    let (host, port) = address(props)?;
    let mut place = format!("postgresql://{}:{port}/", host.to_ascii_lowercase());
    for byte in props.get("PGDBNAME").unwrap_or_default().bytes() {
        // Escaped, so that a database's name cannot pass for another path.
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') {
            place.push(char::from(byte));
        } else {
            // Writing to a string cannot fail.
            let _ = write!(place, "%{byte:02X}");
        }
    }
    Ok(place)
}

fn address(props: &Properties) -> Result<(&str, u16), PropertyError> {
    let host = props.get("PGHOST").unwrap_or("localhost");
    let port = props.get("PGPORT").unwrap_or("5432");
    if host.contains(',') || port.contains(',') {
        return Err(PropertyError::HostList);
    }
    // The host ends up in the text that access is checked on.
    if host.is_empty()
        || host
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || "/?#@%\\".contains(c))
    {
        return Err(PropertyError::Invalid("PGHOST"));
    }
    let port = crate::java::long(port)
        .and_then(|port| u16::try_from(port).ok())
        .filter(|port| *port > 0)
        .ok_or(PropertyError::Invalid("PGPORT"))?;
    Ok((host, port))
}

fn timeout(props: &Properties) -> Result<Duration, PropertyError> {
    let seconds = |name: &'static str, default: u32| {
        props.get(name).map_or(Ok(default), |text| {
            crate::java::long(text)
                .and_then(|value| u32::try_from(value).ok())
                .ok_or(PropertyError::Invalid(name))
        })
    };
    let login = seconds("loginTimeout", 0)?;
    let connect = seconds("connectTimeout", CONNECT_TIMEOUT)?;
    Ok(match (login, connect) {
        (0, 0) => NO_TIMEOUT,
        (0, connect) => Duration::from_secs(connect.into()) + SIGN_IN,
        (login, _) => Duration::from_secs(login.into()),
    })
}

#[cfg(test)]
#[path = "connection_tests.rs"]
mod tests;
