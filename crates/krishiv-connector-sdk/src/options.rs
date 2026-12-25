// SPDX-License-Identifier: Apache-2.0
//! Option declarations and the classified values a connector receives.

use crate::{ConnectorError, Secret};
use std::collections::BTreeMap;

/// The type of an option, for validation and docs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OptionKind {
    /// Free text.
    String,
    /// `true`/`false`.
    Bool,
    /// A signed integer.
    Integer,
    /// A duration as the engine's time strings write it (`30s`, `15 min`); a connector reads the value with
    /// [`StreamContext::duration_ms`](crate::StreamContext::duration_ms).
    Duration,
}

/// One declared option. `sensitive` options are resolved as secrets and never shown in EXPLAIN or errors;
/// `Debug` hides the default of a sensitive option.
#[derive(Clone)]
#[non_exhaustive]
pub struct OptionSpec {
    /// Option name (matched case-insensitively).
    pub name: String,
    /// Value type.
    pub kind: OptionKind,
    /// Whether the value is a secret.
    pub sensitive: bool,
    /// Whether the option must be given (unless it has a default).
    pub required: bool,
    /// Default used when the option is absent.
    pub default: Option<String>,
    /// One-line documentation.
    pub doc: String,
}

impl OptionSpec {
    /// A plain (non-sensitive), optional option without a default.
    #[must_use]
    pub fn new(name: &str, kind: OptionKind, doc: &str) -> Self {
        Self {
            name: name.to_owned(),
            kind,
            sensitive: false,
            required: false,
            default: None,
            doc: doc.to_owned(),
        }
    }

    /// Mark the option sensitive.
    #[must_use]
    pub fn sensitive(mut self) -> Self {
        self.sensitive = true;
        self
    }

    /// Mark the option required.
    #[must_use]
    pub fn required(mut self) -> Self {
        self.required = true;
        self
    }

    /// Set the default.
    #[must_use]
    pub fn with_default(mut self, default: &str) -> Self {
        self.default = Some(default.to_owned());
        self
    }
}

impl std::fmt::Debug for OptionSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let default: Option<&dyn std::fmt::Debug> = match &self.default {
            None => None,
            Some(_) if self.sensitive => Some(&Redacted),
            Some(d) => Some(d),
        };
        f.debug_struct("OptionSpec")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("sensitive", &self.sensitive)
            .field("required", &self.required)
            .field("default", &default)
            .field("doc", &self.doc)
            .finish()
    }
}

/// What `Debug` prints in place of a sensitive default.
struct Redacted;

impl std::fmt::Debug for Redacted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("..")
    }
}

/// A classified option value.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum OptionValue {
    /// A plain value.
    Plain(String),
    /// A resolved secret.
    Secret(Secret),
}

/// The options of one open: keys are lower-cased.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Options(BTreeMap<String, OptionValue>);

impl Options {
    /// Empty options.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a value under the lower-cased key.
    pub fn insert(&mut self, key: &str, value: OptionValue) {
        self.0.insert(key.to_ascii_lowercase(), value);
    }

    /// The raw value.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&OptionValue> {
        self.0.get(&key.to_ascii_lowercase())
    }

    /// A plain string option; a secret under this key is an error (ask for [`Options::secret`]).
    ///
    /// # Errors
    /// `invalid_option` when the value is a secret.
    pub fn string(&self, key: &str) -> Result<Option<&str>, ConnectorError> {
        match self.get(key) {
            None => Ok(None),
            Some(OptionValue::Plain(v)) => Ok(Some(v)),
            Some(OptionValue::Secret(_)) => Err(ConnectorError::invalid_option(
                key,
                "is sensitive; read it as a secret",
            )),
        }
    }

    /// A required plain string option.
    ///
    /// # Errors
    /// `invalid_option` when the option is missing or sensitive.
    pub fn require(&self, key: &str) -> Result<&str, ConnectorError> {
        self.string(key)?
            .ok_or_else(|| ConnectorError::invalid_option(key, "is required"))
    }

    /// A secret option.
    #[must_use]
    pub fn secret(&self, key: &str) -> Option<&Secret> {
        match self.get(key) {
            Some(OptionValue::Secret(s)) => Some(s),
            _ => None,
        }
    }

    /// Option keys in order (safe to display: never values).
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    /// Number of options.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no options.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_case_insensitive_and_secrets_stay_out_of_string() {
        let mut o = Options::new();
        o.insert("URL", OptionValue::Plain("jdbc:x".into()));
        o.insert("Password", OptionValue::Secret(Secret::new("pw")));
        assert_eq!(o.require("url").unwrap(), "jdbc:x");
        assert!(o.string("password").is_err());
        assert_eq!(o.secret("PASSWORD").unwrap().expose(), "pw");
        assert!(o.require("missing").is_err());
        assert_eq!(o.keys().collect::<Vec<_>>(), ["password", "url"]);
        assert!(!format!("{o:?}").contains("\"pw\""));
        assert_eq!(o.len(), 2);
        assert!(!o.is_empty());
    }

    #[test]
    fn spec_builders() {
        let s = OptionSpec::new("password", OptionKind::String, "db password")
            .sensitive()
            .with_default("");
        assert!(s.sensitive);
        assert_eq!(s.default.as_deref(), Some(""));
    }

    #[test]
    fn debug_hides_a_sensitive_default_in_either_builder_order() {
        let a = OptionSpec::new("password", OptionKind::String, "db password")
            .sensitive()
            .with_default("canary-secret");
        let b = OptionSpec::new("password", OptionKind::String, "db password")
            .with_default("canary-secret")
            .sensitive();
        for s in [a, b] {
            let shown = format!("{s:?} {s:#?}");
            assert!(!shown.contains("canary-secret"), "{shown}");
            assert!(shown.contains("password"), "{shown}");
        }
        let plain = OptionSpec::new("rows", OptionKind::Integer, "row count").with_default("10");
        assert!(format!("{plain:?}").contains("\"10\""));
    }
}
