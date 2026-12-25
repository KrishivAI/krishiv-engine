// SPDX-License-Identifier: Apache-2.0
//! How a session is restricted ([`SessionMode`]).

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
    /// [`Self::NoPaths`], and only with built-in functions (a remote MCP caller's session for a
    /// write tool).
    NoPathsBuiltins,
}

impl SessionMode {
    /// Whether the session is restricted at all: the changes of its own state, client code and
    /// the bookkeeping calls of a restricted session are refused.
    pub(crate) fn restricted(self) -> bool {
        self != Self::Full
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
            Self::NoPathsBuiltins => "no-paths, built-in functions only",
        }
    }
}
