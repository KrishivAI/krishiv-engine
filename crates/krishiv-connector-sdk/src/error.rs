// SPDX-License-Identifier: Apache-2.0
//! The connector error: a class, a SQLSTATE and text. The engine adapter maps it to its own error type.

use std::error::Error;
use std::fmt;

/// What went wrong, coarsely; picks the default class and SQLSTATE.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectorErrorKind {
    /// The connector does not support the request.
    Unsupported,
    /// A user option is missing or invalid.
    InvalidOption,
    /// The named object does not exist.
    NotFound,
    /// An I/O or remote-service failure.
    Io,
    /// The operation was cancelled.
    Cancelled,
    /// Anything else.
    Other,
}

/// A connector failure. Text must never contain a secret value; the adapter also scrubs exact secret values.
#[derive(Debug)]
#[non_exhaustive]
pub struct ConnectorError {
    /// Coarse kind.
    pub kind: ConnectorErrorKind,
    /// Error class (Spark class names or `KRISHIV_*`). An error made with [`other`](Self::other) reaches
    /// the caller with this class when the engine's registry has it and [`parameters`](Self::parameters)
    /// are the ones it takes. Every other error is mapped by [`kind`](Self::kind) (`Unsupported` to
    /// `KRISHIV_UNSUPPORTED_FEATURE`, `InvalidOption`, `NotFound` and `Cancelled` to `KRISHIV_CONNECTOR_*`,
    /// `Io` and `Other` to `KRISHIV_CONNECTOR_IO`) and keeps the message.
    pub class: String,
    /// SQLSTATE, for the connector's own logs and tests: the caller sees the registered one of the class.
    pub sqlstate: String,
    /// Human-readable message.
    pub message: String,
    /// The message parameters of [`class`](Self::class), by name.
    pub parameters: Vec<(String, String)>,
    /// The underlying cause, if any.
    pub source: Option<Box<dyn Error + Send + Sync>>,
}

impl ConnectorError {
    fn new(
        kind: ConnectorErrorKind,
        class: &str,
        sqlstate: &str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            class: class.to_owned(),
            sqlstate: sqlstate.to_owned(),
            message: message.into(),
            parameters: Vec::new(),
            source: None,
        }
    }

    /// The request is not supported (`KRISHIV_UNSUPPORTED_FEATURE`, 0A000).
    #[must_use]
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(
            ConnectorErrorKind::Unsupported,
            "KRISHIV_UNSUPPORTED_FEATURE",
            "0A000",
            message,
        )
    }

    /// A user option is invalid (`KRISHIV_CONNECTOR_INVALID_OPTION`, 42000).
    #[must_use]
    pub fn invalid_option(name: &str, message: impl Into<String>) -> Self {
        Self::new(
            ConnectorErrorKind::InvalidOption,
            "KRISHIV_CONNECTOR_INVALID_OPTION",
            "42000",
            format!("option `{name}`: {}", message.into()),
        )
    }

    /// The named object does not exist (`KRISHIV_CONNECTOR_NOT_FOUND`, 42704).
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(
            ConnectorErrorKind::NotFound,
            "KRISHIV_CONNECTOR_NOT_FOUND",
            "42704",
            message,
        )
    }

    /// An I/O or remote failure (`KRISHIV_CONNECTOR_IO`, 58030).
    #[must_use]
    pub fn io(message: impl Into<String>) -> Self {
        Self::new(
            ConnectorErrorKind::Io,
            "KRISHIV_CONNECTOR_IO",
            "58030",
            message,
        )
    }

    /// The operation was cancelled (`KRISHIV_CONNECTOR_CANCELLED`, 57014).
    #[must_use]
    pub fn cancelled() -> Self {
        Self::new(
            ConnectorErrorKind::Cancelled,
            "KRISHIV_CONNECTOR_CANCELLED",
            "57014",
            "cancelled",
        )
    }

    /// An error with an explicit class and SQLSTATE. With the class's parameters
    /// ([`with_parameter`](Self::with_parameter)) the engine reports that class and writes its registered
    /// text; otherwise it reports `KRISHIV_CONNECTOR_IO` with this message (see [`ConnectorError::class`]).
    #[must_use]
    pub fn other(class: &str, sqlstate: &str, message: impl Into<String>) -> Self {
        Self::new(ConnectorErrorKind::Other, class, sqlstate, message)
    }

    /// Add the message parameter `name` of the error's class.
    #[must_use]
    pub fn with_parameter(mut self, name: &str, value: impl Into<String>) -> Self {
        self.parameters.push((name.to_owned(), value.into()));
        self
    }

    /// Attach the underlying cause.
    #[must_use]
    pub fn with_source(mut self, source: impl Error + Send + Sync + 'static) -> Self {
        self.source = Some(Box::new(source));
        self
    }
}

impl fmt::Display for ConnectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.class, self.message)
    }
}

impl Error for ConnectorError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|e| e as &(dyn Error + 'static))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constructors_set_class_and_sqlstate() {
        let e = ConnectorError::invalid_option("url", "must start with jdbc:");
        assert_eq!(e.kind, ConnectorErrorKind::InvalidOption);
        assert_eq!(e.sqlstate, "42000");
        assert_eq!(
            e.to_string(),
            "[KRISHIV_CONNECTOR_INVALID_OPTION] option `url`: must start with jdbc:"
        );
        assert_eq!(
            ConnectorError::unsupported("x").class,
            "KRISHIV_UNSUPPORTED_FEATURE"
        );
        assert_eq!(ConnectorError::not_found("t").sqlstate, "42704");
        assert_eq!(
            ConnectorError::cancelled().kind,
            ConnectorErrorKind::Cancelled
        );
    }

    #[test]
    fn parameters_keep_their_names_and_order() {
        let e = ConnectorError::other("C", "XX000", "m")
            .with_parameter("topic", "t")
            .with_parameter("offset", "4");
        let pairs: Vec<_> = e
            .parameters
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str()))
            .collect();
        assert_eq!(pairs, [("topic", "t"), ("offset", "4")]);
        assert!(ConnectorError::io("m").parameters.is_empty());
    }

    #[test]
    fn source_is_chained() {
        let e = ConnectorError::io("read failed").with_source(std::io::Error::other("boom"));
        assert_eq!(
            Error::source(&e).map(ToString::to_string).as_deref(),
            Some("boom")
        );
        assert!(Error::source(&ConnectorError::other("C", "XX000", "m")).is_none());
    }
}
