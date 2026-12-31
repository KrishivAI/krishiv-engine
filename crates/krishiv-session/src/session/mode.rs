// SPDX-License-Identifier: Apache-2.0
//! How a session is restricted ([`SessionMode`]) and what a child session takes from its
//! parent ([`SessionParts`]).

use std::sync::Arc;

use krishiv_common::principal::Principal;
use krishiv_plan::analyzer::{AccessPolicy, FunctionRegistry, SparkProfile};

use crate::AdmissionController;

/// How a session is restricted by the way it was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionMode {
    /// The principal's ordinary session.
    Full,
    /// Only reads (ON-E1), and only by name: no path.
    ReadOnly,
    /// [`Self::ReadOnly`], and only with built-in functions: no user function runs, whoever named
    /// it (a remote MCP caller's session).
    ReadOnlyBuiltins,
    /// Reads, writes and DDL under the principal's grants, but no path, no client code and no
    /// change of the session beyond its own current catalog and namespace (WR-1).
    NoPaths,
    /// Built to answer one `CheckStatement` call (ADR 0077) and dropped: it analyzes a statement
    /// and never runs one. Its denials are not recorded, SQL text reads no environment variable,
    /// and catalogs are asked for metadata only.
    Check,
    /// [`Self::NoPaths`], and only with built-in functions (a remote MCP caller's session for a
    /// write tool).
    NoPathsBuiltins,
}

impl SessionMode {
    /// Whether the session is restricted at all: the changes of its own state, client code and
    /// the bookkeeping calls of a restricted session are refused.
    pub(crate) fn restricted(self) -> bool {
        !matches!(self, Self::Full | Self::Check)
    }

    /// Whether the session only reads.
    pub(crate) fn reads_only(self) -> bool {
        matches!(self, Self::ReadOnly | Self::ReadOnlyBuiltins)
    }

    /// Whether the session reads and writes by name only (WR-1).
    pub(crate) fn no_paths(self) -> bool {
        matches!(self, Self::NoPaths | Self::NoPathsBuiltins)
    }

    /// Whether the session runs built-in functions only, and replaces no `${...}`.
    pub(crate) fn builtins_only(self) -> bool {
        matches!(self, Self::ReadOnlyBuiltins | Self::NoPathsBuiltins)
    }

    /// The mode's name in `KRISHIV_SESSION_MODE_NOT_ALLOWED`.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::ReadOnly => "read-only",
            Self::ReadOnlyBuiltins => "read-only, built-in functions only",
            Self::NoPaths => "no-paths",
            Self::Check => "check",
            Self::NoPathsBuiltins => "no-paths, built-in functions only",
        }
    }
}

/// What a session keeps from its builder, and a child session from its
/// parent ([`super::Session::new_session`]).
pub(super) struct SessionParts {
    pub(super) profile: SparkProfile,
    pub(super) principal: Arc<Principal>,
    pub(super) policy: Arc<dyn AccessPolicy>,
    pub(super) grants: Option<Arc<crate::grants::GrantsPolicy>>,
    pub(super) functions: Option<Arc<dyn FunctionRegistry>>,
    pub(super) admission: Option<Arc<dyn AdmissionController>>,
    pub(super) mode: SessionMode,
    pub(super) data_only: bool,
    pub(super) managed: Option<Arc<crate::grants::ManagedDirs>>,
    pub(super) check: Option<Arc<crate::catalog_registry::CheckNotes>>,
    /// Whether `policy` also refuses the query history ([`super::Session::clone_read_only`]).
    pub(super) hides_history: bool,
}
