// SPDX-License-Identifier: Apache-2.0
//! The rows and values a catalog lets the caller read of one table ([`ReadRestriction`]): the
//! `read-restrictions` of an Iceberg REST catalog, already checked against the table's schema.
//!
//! A catalog returns one with the table ([`super::TableMeta::restriction`]); [`super::row_policy`] places it, and
//! what the access policy answered, below one `SecurityBarrier`. It is built here as resolved expressions, never
//! as text a name lookup reads, so nothing in the reader's session changes its meaning.
//!
//! The row filter is two-valued and is read two ways: by the Iceberg expression spec (a comparison with NULL is
//! false, `<`, `<=`, `>`, `>=` with NaN are false, `-0.0` equals `0.0`) and by the order of Iceberg's Java evaluator
//! (NULL, then the numbers with `-0.0` before `0.0`, then NaN). A row shows when both readings of the whole filter
//! show it ([`Reading::Both`]). Anything that does not fit the columns read makes [`predicate`] or [`mask`] answer
//! `None`, and the read is refused.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

pub use krishiv_kernels::iceberg_mask::{FixedShape, MaskAction};
use krishiv_types::DataType;

use super::SparkProfile;
use super::exprs::literal_type;
use super::subquery::{boolean, call};
use crate::{
    BoundColumn, Builtin, CastMode, Expr, ExprNode, FunctionId, FunctionKind, Literal, LogicalPlan,
    ResolvedExpr, ResolvedFunction,
};

/// The deepest row filter built.
const MAX_FILTER_DEPTH: usize = 128;

/// The function that masks a column of a restricted table. Only the analyzer builds it.
pub const MASK: &str = "__iceberg_mask";

/// The function that masks with the query's salt (`sha-256-query-local`): its answer differs from run to
/// run, so nothing kept from one query may answer another.
pub const SALTED_MASK: &str = "__iceberg_mask_salted";

/// Whether the plan masks a column with the query's salt (`sha-256-query-local` of an Iceberg REST catalog's read
/// restrictions), its subqueries included. Such a plan's answer differs from run to run: no cache keeps it.
#[must_use]
pub fn needs_query_salt(root: &Arc<LogicalPlan>) -> bool {
    let mut stack = vec![root];
    let mut seen = HashSet::new();
    let mut seen_exprs = HashSet::new();
    let mut found = false;
    while let Some(p) = stack.pop() {
        if found {
            return true;
        }
        if !seen.insert(Arc::as_ptr(p)) {
            continue;
        }
        p.for_each_child(&mut |c| stack.push(c));
        p.for_each_expr(&mut |e| {
            let mut exprs = vec![e];
            while let Some(e) = exprs.pop() {
                if !seen_exprs.insert(Arc::as_ptr(e)) {
                    continue;
                }
                match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Function(f)) => {
                        found |= f.id.name() == SALTED_MASK;
                    }
                    ExprNode::Subquery { plan, .. } => stack.push(plan),
                    _ => {}
                }
                e.for_each_child(&mut |c| exprs.push(c));
            }
        });
    }
    found
}

/// What the caller may read of a table. `Debug` hides the filter and the masks: they are the catalog's rules, not
/// the reader's to see.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct ReadRestriction {
    /// The rows the caller may see; `None` for all.
    pub row_filter: Option<RowPredicate>,
    /// The masked columns, by name as [`super::TableMeta::columns`] spells them.
    pub masks: BTreeMap<String, ColumnMask>,
}

impl ReadRestriction {
    /// Whether it restricts nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.row_filter.is_none() && self.masks.is_empty()
    }
}

impl fmt::Debug for ReadRestriction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReadRestriction(..)")
    }
}

/// The mask of one column.
#[derive(Clone, PartialEq, Eq)]
pub enum ColumnMask {
    /// `replace-with-null`: NULL in every row; refused on a column that takes no NULL.
    Null,
    /// A mask computed from the value.
    Apply(MaskAction),
}

impl fmt::Debug for ColumnMask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ColumnMask(..)")
    }
}

/// How [`RowPredicate::Compare`] compares. `!=` is [`RowPredicate::Not`] of [`Self::Eq`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredicateOp {
    /// `=`
    Eq,
    /// `<`
    Lt,
    /// `<=`
    LtEq,
    /// `>`
    Gt,
    /// `>=`
    GtEq,
}

/// A row filter over the table's top-level columns, true or false for every row (see the module's text on NULL,
/// NaN and the two zeros). A constant has exactly its column's type and is neither NULL nor NaN.
#[derive(Clone, PartialEq, Eq)]
pub enum RowPredicate {
    /// `true` or `false`.
    Always(bool),
    /// Every part holds; true without parts.
    And(Vec<Self>),
    /// Some part holds; false without parts.
    Or(Vec<Self>),
    /// The part does not hold.
    Not(Box<Self>),
    /// The column is NULL.
    IsNull(String),
    /// The column, a `FLOAT` or `DOUBLE`, is NaN.
    IsNan(String),
    /// The column compared with a constant.
    Compare {
        /// The comparison.
        op: PredicateOp,
        /// The column, on the left.
        column: String,
        /// The constant.
        value: Literal,
    },
    /// The column equals one of the constants.
    In {
        /// The column.
        column: String,
        /// The constants.
        values: Vec<Literal>,
    },
    /// The column, a `STRING`, starts with the text.
    StartsWith {
        /// The column.
        column: String,
        /// The text.
        prefix: String,
    },
}

impl fmt::Debug for RowPredicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RowPredicate(..)")
    }
}

/// `p` over `columns` as a boolean that is never NULL; `None` if it does not fit them.
pub(super) fn predicate(p: &RowPredicate, columns: &[&BoundColumn]) -> Option<Arc<Expr>> {
    build(p, columns, Reading::Both { shown: true }, MAX_FILTER_DEPTH)
}

/// Which of the two readings of the module's text an expression answers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reading {
    /// The expression spec's.
    Spec,
    /// The order of Iceberg's Java evaluator.
    Java,
    /// Both in one test: true where both are true if `shown` (a true test shows the row), else, below an odd number
    /// of `NOT`s, true where one of them is.
    Both { shown: bool },
}

impl Reading {
    /// The answer where the spec says `spec` and Java `java`.
    fn of(self, spec: bool, java: bool) -> bool {
        match self {
            Self::Spec => spec,
            Self::Java => java,
            Self::Both { shown: true } => spec && java,
            Self::Both { shown: false } => spec || java,
        }
    }

    /// The reading of what a `NOT` negates.
    fn negated(self) -> Self {
        match self {
            Self::Both { shown } => Self::Both { shown: !shown },
            one => one,
        }
    }
}

/// Whether the two readings can answer `p` differently for some row. Past the depth [`build`] takes the answer does
/// not matter: it refuses `p`.
fn differs(p: &RowPredicate, columns: &[&BoundColumn], depth: usize) -> bool {
    let Some(depth) = depth.checked_sub(1) else {
        return false;
    };
    match p {
        RowPredicate::And(parts) | RowPredicate::Or(parts) => {
            parts.iter().any(|p| differs(p, columns, depth))
        }
        RowPredicate::Not(p) => differs(p, columns, depth),
        RowPredicate::Compare {
            op,
            column: name,
            value,
        } => {
            zero(value).is_some()
                || column(name, columns).is_some_and(|c| match op {
                    PredicateOp::Eq => false,
                    PredicateOp::Lt | PredicateOp::LtEq => c.nullable,
                    PredicateOp::Gt | PredicateOp::GtEq => {
                        matches!(c.data_type, DataType::Float | DataType::Double)
                    }
                })
        }
        RowPredicate::In { values, .. } => lone_zero(values).is_some(),
        RowPredicate::Always(_)
        | RowPredicate::IsNull(_)
        | RowPredicate::IsNan(_)
        | RowPredicate::StartsWith { .. } => false,
    }
}

/// `p` over `columns` under `reading`; `None` if it does not fit them.
fn build(
    p: &RowPredicate,
    columns: &[&BoundColumn],
    reading: Reading,
    depth: usize,
) -> Option<Arc<Expr>> {
    // Where a part's two answers joined part by part are not the answers of the whole (an `OR` of two parts, each
    // true under one reading only, is true under both), each reading is built on its own.
    if let Reading::Both { shown } = reading
        && let (RowPredicate::Or(parts), true) | (RowPredicate::And(parts), false) = (p, shown)
        && parts
            .iter()
            .filter(|p| differs(p, columns, depth))
            .nth(1)
            .is_some()
    {
        let spec = build(p, columns, Reading::Spec, depth)?;
        let java = build(p, columns, Reading::Java, depth)?;
        let op = if shown { Builtin::And } else { Builtin::Or };
        return Some(boolean(op, vec![spec, java]));
    }
    let depth = depth.checked_sub(1)?;
    let joined = |parts: &[RowPredicate], op: Builtin, empty: bool| -> Option<Arc<Expr>> {
        let mut built = parts
            .iter()
            .map(|p| build(p, columns, reading, depth))
            .collect::<Option<Vec<_>>>()?;
        if built.is_empty() {
            return Some(constant(Literal::Boolean(empty)));
        }
        // Joined in pairs: a long list of parts stays a shallow tree.
        while built.len() > 1 {
            built = built
                .chunks(2)
                .map(|pair| match pair {
                    [a, b] => boolean(op, vec![Arc::clone(a), Arc::clone(b)]),
                    rest => Arc::clone(&rest[0]),
                })
                .collect();
        }
        built.pop()
    };
    match p {
        RowPredicate::Always(b) => Some(constant(Literal::Boolean(*b))),
        RowPredicate::And(parts) => joined(parts, Builtin::And, true),
        RowPredicate::Or(parts) => joined(parts, Builtin::Or, false),
        RowPredicate::Not(p) => Some(negated(build(p, columns, reading.negated(), depth)?)),
        RowPredicate::IsNull(name) => {
            let c = column(name, columns)?;
            Some(boolean(Builtin::IsNull, vec![column_expr(c)]))
        }
        RowPredicate::IsNan(name) => {
            let c = column(name, columns)?;
            present(c, is_nan(c)?)
        }
        RowPredicate::Compare {
            op,
            column: name,
            value,
        } => {
            let c = column(name, columns)?;
            fits(value, c).then_some(())?;
            compare(*op, c, value, reading)
        }
        RowPredicate::In {
            column: name,
            values,
        } => {
            let c = column(name, columns)?;
            values.iter().all(|v| fits(v, c)).then_some(())?;
            if values.is_empty() {
                return Some(constant(Literal::Boolean(false)));
            }
            let mut args = vec![column_expr(c)];
            args.extend(values.iter().cloned().map(constant));
            let mut test = boolean(Builtin::In, args);
            // The zero of the other sign is in the list by the spec, not by Java.
            if let Some(negative) = lone_zero(values)
                && !reading.of(true, false)
            {
                test = boolean(Builtin::And, vec![test, negated(is_zero(c, !negative))]);
            }
            present(c, test)
        }
        RowPredicate::StartsWith {
            column: name,
            prefix,
        } => {
            let c = column(name, columns)?;
            (c.data_type == DataType::String).then_some(())?;
            let args = vec![column_expr(c), constant(Literal::String(prefix.clone()))];
            present(
                c,
                registry("startswith", args, DataType::Boolean, c.nullable)?,
            )
        }
    }
}

/// `c <op> value` under `reading`.
fn compare(
    op: PredicateOp,
    c: &BoundColumn,
    value: &Literal,
    reading: Reading,
) -> Option<Arc<Expr>> {
    let builtin = match op {
        PredicateOp::Eq => Builtin::Eq,
        PredicateOp::Lt => Builtin::Lt,
        PredicateOp::LtEq => Builtin::LtEq,
        PredicateOp::Gt => Builtin::Gt,
        PredicateOp::GtEq => Builtin::GtEq,
    };
    let mut test = boolean(builtin, vec![column_expr(c), constant(value.clone())]);
    if let Some(negative) = zero(value) {
        // The zero of the other sign: equal to the constant in the spec, before or after it in Java.
        let spec = matches!(op, PredicateOp::Eq | PredicateOp::LtEq | PredicateOp::GtEq);
        let java = if negative {
            matches!(op, PredicateOp::Gt | PredicateOp::GtEq)
        } else {
            matches!(op, PredicateOp::Lt | PredicateOp::LtEq)
        };
        let wanted = reading.of(spec, java);
        // `test` compares as the spec does.
        if wanted != spec {
            let other = is_zero(c, !negative);
            test = if wanted {
                boolean(Builtin::Or, vec![test, other])
            } else {
                boolean(Builtin::And, vec![test, negated(other)])
            };
        }
    }
    match op {
        // Java's order has NaN above every number, as Spark's: only the spec says false.
        PredicateOp::Gt | PredicateOp::GtEq if !reading.of(false, true) => {
            present(c, not_nan(c, test)?)
        }
        // Java's order has NULL below every value: only the spec says false.
        PredicateOp::Lt | PredicateOp::LtEq if c.nullable && reading.of(false, true) => {
            let null = boolean(Builtin::IsNull, vec![column_expr(c)]);
            Some(boolean(Builtin::Or, vec![null, test]))
        }
        _ => present(c, test),
    }
}

/// Whether `v` is a floating-point zero, and then whether it is the negative one.
fn zero(v: &Literal) -> Option<bool> {
    match v {
        Literal::Float(x) if *x == 0.0 => Some(x.is_sign_negative()),
        Literal::Double(x) if *x == 0.0 => Some(x.is_sign_negative()),
        _ => None,
    }
}

/// The sign ([`zero`]) of the one zero in `values`; `None` if they hold none or both.
fn lone_zero(values: &[Literal]) -> Option<bool> {
    let has = |negative| values.iter().any(|v| zero(v) == Some(negative));
    match (has(true), has(false)) {
        (true, false) => Some(true),
        (false, true) => Some(false),
        _ => None,
    }
}

/// Whether `c`, a `FLOAT` or `DOUBLE`, is the zero of that sign. Spark's comparisons hold the two equal, its text
/// does not.
fn is_zero(c: &BoundColumn, negative: bool) -> Arc<Expr> {
    let text = Arc::new(Expr::new(ExprNode::Cast {
        expr: column_expr(c),
        to: DataType::String,
        mode: CastMode::Ansi,
    }));
    let zero = if negative { "-0.0" } else { "0.0" };
    boolean(
        Builtin::Eq,
        vec![text, constant(Literal::String(zero.to_owned()))],
    )
}

/// `c` under `mask`; `None` if the mask does not take the column.
pub(super) fn mask(mask: &ColumnMask, c: &BoundColumn) -> Option<(Arc<Expr>, bool)> {
    match mask {
        ColumnMask::Null => c.nullable.then(|| {
            let null = constant(Literal::Null(Some(c.data_type.clone())));
            (null, true)
        }),
        ColumnMask::Apply(action) => {
            action.takes(&c.data_type).then_some(())?;
            let name = if *action == MaskAction::Sha256QueryLocal {
                SALTED_MASK
            } else {
                MASK
            };
            let nullable = c.nullable && action.keeps_null();
            let args = vec![constant(Literal::String(action.text())), column_expr(c)];
            Some((
                registry(name, args, c.data_type.clone(), nullable)?,
                nullable,
            ))
        }
    }
}

/// The one column of the name, spelled exactly.
fn column<'c>(name: &str, columns: &[&'c BoundColumn]) -> Option<&'c BoundColumn> {
    let mut found = columns.iter().filter(|c| c.name == name);
    let c = found.next()?;
    found.next().is_none().then_some(*c)
}

/// Whether `v` is a constant `c` is compared with: of the column's own type, not NULL and not NaN.
fn fits(v: &Literal, c: &BoundColumn) -> bool {
    let number = match v {
        Literal::Null(_) => false,
        Literal::Float(x) => !x.is_nan(),
        Literal::Double(x) => !x.is_nan(),
        _ => true,
    };
    number && literal_type(v).as_ref() == Some(&c.data_type)
}

fn constant(v: Literal) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Literal(v)))
}

fn column_expr(c: &BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        c.clone(),
    ))))
}

fn negated(test: Arc<Expr>) -> Arc<Expr> {
    boolean(Builtin::Not, vec![test])
}

/// `test`, false where `c` is NULL.
fn present(c: &BoundColumn, test: Arc<Expr>) -> Option<Arc<Expr>> {
    if !c.nullable {
        return Some(test);
    }
    let here = call(
        Builtin::IsNotNull,
        vec![column_expr(c)],
        DataType::Boolean,
        false,
    );
    Some(boolean(Builtin::And, vec![here, test]))
}

/// `test`, false where `c` is NaN.
fn not_nan(c: &BoundColumn, test: Arc<Expr>) -> Option<Arc<Expr>> {
    if !matches!(c.data_type, DataType::Float | DataType::Double) {
        return Some(test);
    }
    Some(boolean(Builtin::And, vec![negated(is_nan(c)?), test]))
}

fn is_nan(c: &BoundColumn) -> Option<Arc<Expr>> {
    let arg = match c.data_type {
        DataType::Double => column_expr(c),
        DataType::Float => Arc::new(Expr::new(ExprNode::Cast {
            expr: column_expr(c),
            to: DataType::Double,
            mode: CastMode::Ansi,
        })),
        _ => return None,
    };
    registry("isnan", vec![arg], DataType::Boolean, false)
}

/// A resolved call of a built-in function by its registered name.
fn registry(
    name: &str,
    args: Vec<Arc<Expr>>,
    data_type: DataType,
    nullable: bool,
) -> Option<Arc<Expr>> {
    let profile = SparkProfile::ALL.into_iter().max().unwrap_or_default();
    let krishiv_functions::registry::Lookup::Found(def) =
        krishiv_functions::registry::builtins().lookup(name, profile)
    else {
        return None;
    };
    Some(Arc::new(Expr::new(ExprNode::Resolved(
        ResolvedExpr::Function(ResolvedFunction {
            id: FunctionId::Registry {
                name: def.name.to_owned(),
                id: def.id,
            },
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable,
            deterministic: true,
        }),
    ))))
}

#[cfg(test)]
mod tests;
