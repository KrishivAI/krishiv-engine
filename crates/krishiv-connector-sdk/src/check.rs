// SPDX-License-Identifier: Apache-2.0
//! Test and discovery of a source (CN-E2): the requests and results of [`Connector::check`] and
//! [`Connector::discover`].
//!
//! [`Connector::check`]: crate::Connector::check
//! [`Connector::discover`]: crate::Connector::discover

use crate::Options;
use std::fmt;

/// How one setup check ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CheckOutcome {
    /// The check succeeded.
    Passed,
    /// The check failed.
    Failed,
    /// The check did not run (an earlier step failed, or the time limit passed).
    NotRun,
}

/// The result of one setup check. No field may hold a secret; the engine also removes the secret
/// option values it was given from the text.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckResult {
    /// The step, such as `reach`, `tls`, `login` or `read_tables`.
    pub name: String,
    /// How it ended.
    pub outcome: CheckOutcome,
    /// What happened, for a person.
    pub message: String,
    /// What to do about a failure.
    pub fix: Option<String>,
}

impl CheckResult {
    fn new(name: &str, outcome: CheckOutcome, message: String, fix: Option<String>) -> Self {
        Self {
            name: name.to_owned(),
            outcome,
            message,
            fix,
        }
    }

    /// A successful step.
    #[must_use]
    pub fn passed(name: &str) -> Self {
        Self::new(name, CheckOutcome::Passed, String::new(), None)
    }

    /// A failed step with what to do about it.
    #[must_use]
    pub fn failed(name: &str, message: impl Into<String>, fix: impl Into<String>) -> Self {
        Self::new(name, CheckOutcome::Failed, message.into(), Some(fix.into()))
    }

    /// A step that did not run, and why.
    #[must_use]
    pub fn not_run(name: &str, message: impl Into<String>) -> Self {
        Self::new(name, CheckOutcome::NotRun, message.into(), None)
    }
}

/// What a test or a discovery is given: the same options and paths as [`OpenRequest`].
///
/// [`OpenRequest`]: crate::OpenRequest
#[derive(Clone)]
#[non_exhaustive]
pub struct CheckRequest {
    /// The user's options, classified.
    pub options: Options,
    /// The paths, if any.
    pub paths: Vec<String>,
}

/// Paths are counted, not printed: a URL path may carry a password.
impl fmt::Debug for CheckRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CheckRequest")
            .field("options", &self.options)
            .field("paths", &self.paths.len())
            .finish()
    }
}

impl CheckRequest {
    /// A request with these options and paths.
    #[must_use]
    pub fn new(options: Options, paths: Vec<String>) -> Self {
        Self { options, paths }
    }
}

/// What to list.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct DiscoverRequest {
    /// The source.
    pub source: CheckRequest,
    /// List the objects under this namespace; empty for the top level.
    pub under: Vec<String>,
    /// Return at most this many objects.
    pub limit: usize,
}

impl DiscoverRequest {
    /// The top level of `source`, at most `limit` objects.
    #[must_use]
    pub fn new(source: CheckRequest, limit: usize) -> Self {
        Self {
            source,
            under: Vec::new(),
            limit,
        }
    }

    /// List under `namespace` instead of the top level.
    #[must_use]
    pub fn under(mut self, namespace: Vec<String>) -> Self {
        self.under = namespace;
        self
    }
}

/// What a discovered object is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ObjectKind {
    /// A container of other objects (a database or schema).
    Schema,
    /// A table or view.
    Table,
    /// A message topic.
    Topic,
    /// A stream.
    Stream,
}

/// One object a source holds.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DiscoveredObject {
    /// The namespace it is in; empty at the top level.
    pub namespace: Vec<String>,
    /// Its name.
    pub name: String,
    /// What it is.
    pub kind: ObjectKind,
}

impl DiscoveredObject {
    /// The object `name` in `namespace`.
    #[must_use]
    pub fn new(namespace: Vec<String>, name: impl Into<String>, kind: ObjectKind) -> Self {
        Self {
            namespace,
            name: name.into(),
            kind,
        }
    }
}
