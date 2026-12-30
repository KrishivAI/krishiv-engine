// SPDX-License-Identifier: Apache-2.0
//! The nodes of the AI index statements (ADR 0083; a Krishiv extension).

use super::{DdlName, Span, TableOption};

/// `CREATE`, `REFRESH` or `DROP AI INDEX`, or `SHOW AI INDEXES`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AiIndex {
    /// Which statement, and what it names.
    pub command: AiIndexCommand,
    /// Source text.
    pub span: Span,
}

/// One AI index statement.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AiIndexCommand {
    /// `CREATE AI INDEX [IF NOT EXISTS] name ON t (c) [KEY (..)] [USING MODEL 'm'] [OPTIONS (..)]`.
    Create {
        /// The index's name.
        name: String,
        /// The table.
        table: DdlName,
        /// The columns indexed.
        columns: AiIndexColumns,
        /// `KEY (k, ..)`; empty when not written.
        key: Vec<String>,
        /// `USING MODEL 'm'`.
        model: Option<String>,
        /// `OPTIONS (..)`, as written.
        options: Vec<TableOption>,
        /// `IF NOT EXISTS`.
        if_not_exists: bool,
    },
    /// `REFRESH AI INDEX name ON t`.
    Refresh {
        /// The index's name.
        name: String,
        /// The table.
        table: DdlName,
    },
    /// `DROP AI INDEX [IF EXISTS] name ON t`.
    Drop {
        /// The index's name.
        name: String,
        /// The table.
        table: DdlName,
        /// `IF EXISTS`.
        if_exists: bool,
    },
    /// `SHOW AI INDEXES [ON t]`.
    Show {
        /// The table; none lists the current namespace.
        table: Option<DdlName>,
    },
}

/// What `CREATE AI INDEX` indexes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AiIndexColumns {
    /// `(c, ..)`.
    Named(Vec<String>),
    /// `AUTO COLUMNS`.
    Auto,
}
