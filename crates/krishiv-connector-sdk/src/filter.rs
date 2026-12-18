// SPDX-License-Identifier: Apache-2.0
//! Filters offered to a connector, as plain data.

/// A literal in a filter.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Literal {
    /// SQL NULL.
    Null,
    /// Boolean.
    Bool(bool),
    /// 64-bit integer (all integral widths).
    Int(i64),
    /// 64-bit float (both float widths).
    Float(f64),
    /// UTF-8 string.
    Str(String),
    /// Raw bytes.
    Bytes(Vec<u8>),
}

/// A comparison operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompareOp {
    /// `=`
    Eq,
    /// `<>`
    NotEq,
    /// `<`
    Lt,
    /// `<=`
    LtEq,
    /// `>`
    Gt,
    /// `>=`
    GtEq,
}

/// A predicate over columns. A column is a path (`["a", "b"]` is `a.b`).
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Filter {
    /// `column <op> literal`
    Compare {
        /// Column path.
        column: Vec<String>,
        /// Operator.
        op: CompareOp,
        /// Right-hand side.
        value: Literal,
    },
    /// `column IS NULL`
    IsNull(Vec<String>),
    /// `column IS NOT NULL`
    IsNotNull(Vec<String>),
    /// `column IN (...)`
    In {
        /// Column path.
        column: Vec<String>,
        /// Values.
        values: Vec<Literal>,
    },
    /// Conjunction.
    And(Vec<Filter>),
    /// Disjunction.
    Or(Vec<Filter>),
    /// Negation.
    Not(Box<Filter>),
}

/// How much of a filter the connector evaluates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FilterSupport {
    /// Every returned row matches; the engine does not re-check.
    Exact,
    /// The connector may return extra rows; the engine re-checks.
    Inexact,
    /// The connector ignores the filter; the engine applies it.
    Unsupported,
}

/// The answer to `push_filters`: one support value per offered filter, in order, plus opaque state that
/// comes back in the [`ScanRequest`](crate::ScanRequest).
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct PushdownResult {
    /// One entry per offered filter.
    pub support: Vec<FilterSupport>,
    /// Connector state handed back to `plan_scan`.
    pub state: Vec<u8>,
}

impl PushdownResult {
    /// Nothing pushed: `n` filters, all unsupported.
    #[must_use]
    pub fn unsupported(n: usize) -> Self {
        Self {
            support: vec![FilterSupport::Unsupported; n],
            state: Vec::new(),
        }
    }

    /// A result with the given support and state.
    #[must_use]
    pub fn new(support: Vec<FilterSupport>, state: Vec<u8>) -> Self {
        Self { support, state }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_answers_every_filter() {
        let r = PushdownResult::unsupported(3);
        assert_eq!(r.support, vec![FilterSupport::Unsupported; 3]);
        assert!(r.state.is_empty());
    }

    #[test]
    fn filters_compare_structurally() {
        let f = Filter::And(vec![
            Filter::Compare {
                column: vec!["a".into()],
                op: CompareOp::Gt,
                value: Literal::Int(1),
            },
            Filter::Not(Box::new(Filter::IsNull(vec!["b".into(), "c".into()]))),
        ]);
        assert_eq!(f.clone(), f);
    }
}
