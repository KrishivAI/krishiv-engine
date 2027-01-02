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
///
/// # Semantics
///
/// A filter is SQL, evaluated the way Spark evaluates it; a connector that answers
/// [`FilterSupport::Exact`] must return exactly the rows for which the filter is **TRUE**:
///
/// - **Three-valued logic.** A comparison or `IN` with a NULL operand is unknown, not false. A row
///   whose filter is unknown is not returned. `And` is false when any part is false, `Or` is true when
///   any part is true, `Not` of unknown is unknown (so `Not(a > 3)` does not return rows where `a` is
///   NULL). `IN` is true when a value equals the column, otherwise unknown when the column or a listed
///   value is NULL, otherwise false.
/// - **Floating point** follows Spark: `NaN = NaN` is true, NaN sorts above every other value
///   (infinity included), and `-0.0 = 0.0`.
/// - **Strings** compare by their UTF-8 bytes; **bytes** compare lexicographically; `false < true`.
/// - **Mixed numbers.** An [`Literal::Int`] against a float column (or a [`Literal::Float`] against an
///   integer column) compares as `f64`; integers compare exactly.
///
/// [`Filter::evaluate`] is the reference implementation of these rules over an Arrow batch.
///
/// The engine offers no `Not`, no `NotEq` and no [`Literal::Null`] in 0.4 (they are the cases a
/// store's own null handling gets wrong); a connector should still answer them correctly or say
/// [`FilterSupport::Unsupported`].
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
    /// Every returned row matches and every matching row is returned; the engine drops the filter, so
    /// the connector's evaluation is the query's result. "Matches" means the filter is TRUE under the
    /// rules in [`Filter`] (SQL three-valued logic, Spark's NaN ordering, UTF-8 byte order); answer
    /// `Inexact` when the store cannot guarantee them.
    Exact,
    /// The connector may return extra rows; the engine re-checks.
    Inexact,
    /// The connector ignores the filter; the engine applies it.
    Unsupported,
}

/// The answer to `push_filters`: one support value per offered filter, in order, plus opaque state that
/// comes back in the [`ScanRequest`](crate::ScanRequest).
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct PushdownResult {
    /// One entry per offered filter.
    pub support: Vec<FilterSupport>,
    /// Connector state handed back to `plan_scan`.
    pub state: Vec<u8>,
}

// Connector bytes may hold secrets (a signed URL, a token): only their lengths are shown.
impl std::fmt::Debug for PushdownResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PushdownResult")
            .field("support", &self.support)
            .field("state", &format_args!("{} bytes", self.state.len()))
            .finish()
    }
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
