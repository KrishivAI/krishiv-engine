// SPDX-License-Identifier: Apache-2.0
//! delta-spark's own statements (`DeltaSqlBase.g4` v4.4.1), parsed while the Delta grammar is on
//! (`crate::parser::delta`, design `0.4-delta-D1.md` §2).

use super::{DdlName, Span};

/// A delta-spark statement: `VACUUM`, `DESCRIBE HISTORY`, `DESCRIBE DETAIL`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DeltaCommand {
    /// `VACUUM target [LITE | FULL] [USING INVENTORY ..] [RETAIN n HOURS] [DRY RUN]`.
    Vacuum(DeltaVacuum),
    /// `DESC[RIBE] HISTORY target [LIMIT n]`.
    DescribeHistory {
        /// The table.
        target: DeltaTarget,
        /// `LIMIT n`.
        limit: Option<i32>,
        /// Source text.
        span: Span,
    },
    /// `DESC[RIBE] DETAIL target`.
    DescribeDetail {
        /// The table.
        target: DeltaTarget,
        /// Source text.
        span: Span,
    },
}

impl DeltaCommand {
    /// The table the command names.
    #[must_use]
    pub fn target(&self) -> &DeltaTarget {
        match self {
            Self::Vacuum(v) => &v.target,
            Self::DescribeHistory { target, .. } | Self::DescribeDetail { target, .. } => target,
        }
    }

    /// Its source text.
    #[must_use]
    pub const fn span(&self) -> Span {
        match self {
            Self::Vacuum(v) => v.span,
            Self::DescribeHistory { span, .. } | Self::DescribeDetail { span, .. } => *span,
        }
    }

    /// Its name in errors: `VACUUM`, `DESCRIBE HISTORY`, `DESCRIBE DETAIL`.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::Vacuum(_) => "VACUUM",
            Self::DescribeHistory { .. } => "DESCRIBE HISTORY",
            Self::DescribeDetail { .. } => "DESCRIBE DETAIL",
        }
    }
}

/// What a Delta command names: a path (`'/tmp/t'`, string literals joined) or a table name of at
/// most three parts (`` delta.`/tmp/t` `` is a name).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DeltaTarget {
    /// A string literal.
    Path {
        /// The path, unescaped.
        path: String,
        /// Source text.
        span: Span,
    },
    /// A table name (always [`DdlName::Parts`]).
    Table(DdlName),
}

/// `VACUUM` and its modifiers (each at most once; delta-spark refuses a repeat).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DeltaVacuum {
    /// The table.
    pub target: DeltaTarget,
    /// `LITE` or `FULL`.
    pub kind: Option<VacuumKind>,
    /// `USING INVENTORY`.
    pub inventory: Option<VacuumInventory>,
    /// `RETAIN n HOURS`.
    pub retain: Option<VacuumRetain>,
    /// `DRY RUN`.
    pub dry_run: bool,
    /// Source text.
    pub span: Span,
}

/// `LITE` or `FULL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VacuumKind {
    /// `LITE`.
    Lite,
    /// `FULL`.
    Full,
}

/// `USING INVENTORY table` or `USING INVENTORY (query)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum VacuumInventory {
    /// A table name (always [`DdlName::Parts`]).
    Table(DdlName),
    /// A query, its text as written (delta-spark's `extractRawText`).
    Query {
        /// The text between the parentheses.
        text: String,
        /// Source text.
        span: Span,
    },
}

/// `RETAIN number HOURS`: the number's text (its tokens joined, `- 1` is `-1`), checked to convert.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VacuumRetain {
    /// The number as delta-spark's `number.getText` gives it.
    pub text: String,
    /// Source text of the number.
    pub span: Span,
}

impl VacuumRetain {
    /// The hours, as Java's `String.toDouble` reads the text (a `D` suffix is allowed); `None` for
    /// a text it refuses (`10L`, `1BD`), which the parser never keeps.
    #[must_use]
    pub fn hours(&self) -> Option<f64> {
        let t = self.text.strip_suffix(['d', 'D']).unwrap_or(&self.text);
        let digits = t.strip_prefix('-').unwrap_or(t);
        if digits.is_empty()
            || !digits
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
        {
            return None;
        }
        t.parse::<f64>().ok()
    }
}
