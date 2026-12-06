// SPDX-License-Identifier: Apache-2.0
//! Expressions (`booleanExpression` / `valueExpression` / `primaryExpression`),
//! literals, data types and windows.
//!
//! Precedence, loosest first: `OR`, `AND`, `NOT`, predicates (`BETWEEN`,
//! `IN`, `LIKE`, `IS`, ...), comparison, `|`, `^`, `&`, shifts, `+ - ||`,
//! `* / % DIV`, unary `- + ~`, postfix `[i]`, `.field`, `::type`.

use super::{Close, Fail, PR, Parser, QUERY_START};
use crate::ast::{
    BinaryOp, Expr, ExprKind, FrameBound, FrameBoundKind, FrameUnits, Function, FunctionArg, Ident,
    Interval, IntervalValue, LikeQuantifier, Literal, NullTreatment, NumKind, ObjectName,
    Partitioning, SelectItem, Span, TableArgument, TableArgumentPartitioning, TableArgumentSource,
    Truth, UnaryOp, VariantPath, VariantPathPart, VariantPathPartKind, WindowFrame, WindowRef,
    WindowSpec,
};
use crate::keywords::{PRIMARY_WORD, RESERVED_WORD};
use crate::lexer::{Sym, TokenKind, unescape_string};

/// Binding powers, loosest first; prefix `NOT` and unary operators bind as
/// tightly as their level, and predicates sit between `NOT` and the
/// comparisons.
const OR: u8 = 1;
const AND: u8 = 2;
const NOT: u8 = 3;
const PREDICATE: u8 = 4;
/// The loosest operator of a `valueExpression` (comparison).
const VALUE: u8 = 5;
const UNARY: u8 = 12;

/// A pending operator of [`Parser::climb`].
#[derive(Clone, Copy)]
enum Op {
    Binary(BinaryOp, u8),
    /// `NOT` at a source position.
    Not(usize),
    Unary(UnaryOp, usize),
}

impl Op {
    fn bp(self) -> u8 {
        match self {
            Self::Binary(_, bp) => bp,
            Self::Not(_) => NOT,
            Self::Unary(..) => UNARY,
        }
    }
}

pub(super) const CURRENT_LIKE: &[&str] = &[
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "USER",
    "SESSION_USER",
    "CURRENT_TIME",
    "CURRENT_PATH",
];

/// The `currentLike` keyword Spark 4.3 adds (`SqlBaseParser.g4` v4.3.0 `#currentLike`);
/// before 4.3 the word is an identifier.
pub(super) const CURRENT_LIKE_4_3: &str = "LOCALTIME";

const DATETIME_UNITS: &[&str] = &[
    "YEAR",
    "QUARTER",
    "MONTH",
    "WEEK",
    "DAY",
    "DAYOFYEAR",
    "HOUR",
    "MINUTE",
    "SECOND",
    "MILLISECOND",
    "MICROSECOND",
];

/// Functions whose first argument is a `datetimeUnit` keyword.
const TIMESTAMP_UNIT_FUNCTIONS: &[&str] = &[
    "TIMESTAMPADD",
    "DATEADD",
    "DATE_ADD",
    "TIMESTAMPDIFF",
    "DATEDIFF",
    "DATE_DIFF",
    "TIMEDIFF",
];

/// Spark's `unitInUnitToUnit`.
const UNIT_TO_UNIT: &[&str] = &["SECOND", "MINUTE", "HOUR", "DAY", "MONTH", "YEAR"];

/// Words that follow a `NOT` read as a column: no operand of `NOT` starts
/// with them (`NOT IS NULL`, `WHEN y < not THEN not ELSE not END`).
pub(super) const BRANCH_END: &[&str] = &["IS", "AND", "OR", "THEN", "ELSE", "END"];

const INTERVAL_UNITS: &[&str] = &[
    "NANOSECOND",
    "NANOSECONDS",
    "MICROSECOND",
    "MICROSECONDS",
    "MILLISECOND",
    "MILLISECONDS",
    "SECOND",
    "SECONDS",
    "MINUTE",
    "MINUTES",
    "HOUR",
    "HOURS",
    "DAY",
    "DAYS",
    "WEEK",
    "WEEKS",
    "MONTH",
    "MONTHS",
    "YEAR",
    "YEARS",
];

/// Spark's `AstBuilder.visitLogicalBinary`: a balanced tree over the
/// operands of a chain of one operator.
fn balance(mut operands: Vec<Expr>, op: BinaryOp) -> Option<Expr> {
    if operands.len() <= 1 {
        return operands.pop();
    }
    let right = operands.split_off((operands.len() - 1) / 2 + 1);
    let (left, right) = (balance(operands, op)?, balance(right, op)?);
    Some(Expr {
        span: left.span.to(right.span),
        kind: ExprKind::Binary(Box::new(left), op, Box::new(right)),
    })
}

pub(super) fn boxed(e: Expr) -> Box<Expr> {
    Box::new(e)
}

impl Parser<'_> {
    fn mk(&self, kind: ExprKind, start: usize) -> Expr {
        Expr {
            kind,
            span: self.span_from(start),
        }
    }

    /// A full `expression`, one level deeper.
    pub(crate) fn expr(&mut self) -> PR<Expr> {
        self.enter()?;
        let r = self.climb(OR);
        self.depth -= 1;
        r
    }

    /// A `valueExpression` (no `NOT`, predicates, `AND` or `OR`), one
    /// level deeper, with the levels its tree reaches below the current
    /// depth.
    fn value_expr(&mut self) -> PR<(Expr, usize)> {
        self.enter()?;
        let outer = self.peak;
        self.peak = self.depth;
        let r = self.climb(VALUE);
        let height = self.peak + 1 - self.depth;
        self.peak = self.peak.max(outer);
        self.depth -= 1;
        r.map(|e| (e, height))
    }

    pub(super) fn value(&mut self) -> PR<Expr> {
        self.value_expr().map(|(e, _)| e)
    }

    /// Operators binding at least `min_bp`, by precedence climbing over
    /// explicit operator and operand stacks: only operands recurse, so
    /// operator chains and prefix runs cost no stack.
    fn climb(&mut self, min_bp: u8) -> PR<Expr> {
        self.climb_from(min_bp, None)
    }

    /// [`Self::climb`] with an already parsed first operand (and its height).
    fn climb_from(&mut self, min_bp: u8, mut first: Option<(Expr, usize)>) -> PR<Expr> {
        let mut operands: Vec<(Expr, usize)> = vec![];
        let mut ops: Vec<Op> = vec![];
        loop {
            let mut predicated = false;
            if let Some(operand) = first.take() {
                operands.push(operand);
            } else {
                self.prefixes(min_bp, &mut ops);
                if Self::boolean_context(min_bp, &ops) && self.exists_follows() {
                    // `EXISTS (query)` is a `booleanExpression`: only `AND`
                    // and `OR` may follow it.
                    operands.push(self.exists()?);
                    predicated = true;
                } else {
                    operands.push(self.operand()?);
                }
            }
            if !predicated && min_bp <= PREDICATE && self.predicate_follows() {
                self.alias_candidate_here();
                self.reduce(&mut operands, &mut ops, VALUE)?;
                let (e, height) = operands.pop().ok_or(Fail::Syntax)?;
                operands.push(self.predicate(e, height)?);
                predicated = true;
            }
            match self.infix_op() {
                Some((op, bp)) if bp >= min_bp && (!predicated || bp <= AND) => {
                    let floor = if matches!(op, BinaryOp::And | BinaryOp::Or) {
                        bp + 1
                    } else {
                        bp
                    };
                    self.reduce(&mut operands, &mut ops, floor)?;
                    self.alias_candidate_here();
                    self.bump();
                    ops.push(Op::Binary(op, bp));
                }
                _ => break,
            }
        }
        self.reduce(&mut operands, &mut ops, 0)?;
        // With every operator applied, exactly one operand is left.
        operands.pop().map(|(e, _)| e).ok_or(Fail::Syntax)
    }

    /// A top-level predicate, `NOT`, `AND`, `OR` or `EXISTS`: a `booleanExpression`, which the
    /// `valueExpression` of Spark 3.5's `percentile` rule does not take (a parenthesised one is
    /// a primary expression and is fine).
    fn boolean_form(e: &Expr) -> bool {
        match &e.kind {
            ExprKind::Not(_)
            | ExprKind::IsNull { .. }
            | ExprKind::IsTruth { .. }
            | ExprKind::IsDistinctFrom { .. }
            | ExprKind::Between { .. }
            | ExprKind::InList { .. }
            | ExprKind::InSubquery { .. }
            | ExprKind::Like { .. }
            | ExprKind::LikeQuantified { .. }
            | ExprKind::RLike { .. }
            | ExprKind::Exists(_) => true,
            ExprKind::Binary(_, op, _) => matches!(op, BinaryOp::And | BinaryOp::Or),
            _ => false,
        }
    }

    /// Whether a `booleanExpression` may start here: in a boolean context
    /// with no value operator pending (`1 + NOT a` is no expression).
    fn boolean_context(min_bp: u8, ops: &[Op]) -> bool {
        min_bp <= NOT && ops.last().is_none_or(|op| op.bp() <= NOT)
    }

    /// Pushes the prefix operators at the current token: `NOT` / `!` (where
    /// a boolean expression may start) and unary `-` (unless a number
    /// follows), `+`, `~`.
    fn prefixes(&mut self, min_bp: u8, ops: &mut Vec<Op>) {
        loop {
            let start = self.start();
            let not = (self.kw_at(0, "NOT") && !self.not_is_column()) || self.sym_at(0, Sym::Bang);
            let op = if not && Self::boolean_context(min_bp, ops) {
                Op::Not(start)
            } else if self.sym_at(0, Sym::Minus)
                && !matches!(self.kind(1), Some(TokenKind::Number(_)))
            {
                Op::Unary(UnaryOp::Minus, start)
            } else if self.sym_at(0, Sym::Plus) {
                Op::Unary(UnaryOp::Plus, start)
            } else if self.sym_at(0, Sym::Tilde) {
                Op::Unary(UnaryOp::BitNot, start)
            } else {
                return;
            };
            self.bump();
            ops.push(op);
        }
    }

    /// Whether the token before the cursor is the keyword `kw`.
    pub(super) fn kw_before(&self, kw: &str) -> bool {
        self.pos
            .checked_sub(1)
            .and_then(|i| self.toks.get(i))
            .is_some_and(|t| {
                t.kind == TokenKind::Word && crate::keywords::is_kw(t.span.text(self.src), kw)
            })
    }

    /// Whether the token before this one is an arithmetic, bitwise, string
    /// or comparison operator (the word `DIV` included), after which an
    /// operand must follow.
    fn operator_before(&self) -> bool {
        use Sym::{
            Amp, Caret, Concat, Eq, Ge, Gt, Le, Lt, Minus, Neq, NullSafeEq, Percent, Pipe, Plus,
            Shl, Shr, Shru, Slash, Star, Tilde,
        };
        self.pos
            .checked_sub(1)
            .and_then(|i| self.toks.get(i))
            .is_some_and(|t| match t.kind {
                TokenKind::Sym(s) => [
                    Amp, Caret, Concat, Eq, Ge, Gt, Le, Lt, Minus, Neq, NullSafeEq, Percent, Pipe,
                    Plus, Shl, Shr, Shru, Slash, Star, Tilde,
                ]
                .contains(&s),
                // `1 DIV FROM AS x` is `(1 div from) AS x` (Spark 4.2.0 run).
                TokenKind::Word => crate::keywords::is_kw(t.span.text(self.src), "DIV"),
                _ => false,
            })
    }

    /// Whether the token before is `AND`, `OR` or a `LIKE` word (`REGEXP` is `RLIKE`'s other spelling).
    fn logical_operator_before(&self) -> bool {
        self.pos
            .checked_sub(1)
            .and_then(|i| self.toks.get(i))
            .is_some_and(|t| {
                t.kind == TokenKind::Word
                    && ["AND", "OR", "LIKE", "RLIKE", "REGEXP", "ILIKE"]
                        .iter()
                        .any(|w| crate::keywords::is_kw(t.span.text(self.src), w))
            })
    }

    fn exists_follows(&self) -> bool {
        self.kw_at(0, "EXISTS") && self.sym_at(1, Sym::LParen) && self.query_follows(2)
    }

    /// `EXISTS (query)`, with its height below the current depth.
    #[inline(never)]
    fn exists(&mut self) -> PR<(Expr, usize)> {
        let start = self.start();
        self.pos += 2;
        let (q, height) = self.measured(Self::query)?;
        self.expect_sym(Sym::RParen)?;
        self.grow(height + 1)?;
        Ok((self.mk(ExprKind::Exists(Box::new(q)), start), height + 1))
    }

    /// A call argument that may be followed by one of `keywords` (Spark's
    /// special call syntax, `TRIM(c FROM s)`): a `valueExpression` and
    /// `true` when one follows, else the whole argument expression and
    /// `false`. One parse decides, so nested calls never backtrack.
    fn first_arg(&mut self, keywords: &[&str]) -> PR<(Expr, bool)> {
        self.enter()?;
        let outer = self.peak;
        self.peak = self.depth;
        let r = self.climb(VALUE).and_then(|e| {
            if self.any_kw_at(0, keywords) {
                Ok((e, true))
            } else {
                let height = self.peak - self.depth;
                self.climb_from(OR, Some((e, height))).map(|e| (e, false))
            }
        });
        self.peak = self.peak.max(outer);
        self.depth -= 1;
        r
    }

    /// The expression that starts with the parsed primary `first` (of
    /// `height` levels below the current depth), one level deeper.
    pub(super) fn expr_from(&mut self, first: Expr, height: usize) -> PR<Expr> {
        self.enter()?;
        let outer = self.peak;
        self.peak = self.depth + height;
        let start = first.span.start;
        let r = self.postfix(first, start).and_then(|e| {
            let height = self.peak - self.depth;
            self.climb_from(OR, Some((e, height)))
        });
        self.peak = self.peak.max(outer);
        self.depth -= 1;
        r
    }

    /// Applies the operators on `ops` binding at least `floor`; a run of
    /// `AND` (or `OR`) becomes one balanced tree, as Spark builds it.
    #[inline(never)]
    fn reduce(
        &mut self,
        operands: &mut Vec<(Expr, usize)>,
        ops: &mut Vec<Op>,
        floor: u8,
    ) -> PR<()> {
        while let Some(&op) = ops.last().filter(|op| op.bp() >= floor) {
            ops.pop();
            let (expr, height) = match op {
                Op::Not(start) | Op::Unary(_, start) => {
                    let (e, h) = operands.pop().ok_or(Fail::Syntax)?;
                    let span = Span::new(start, e.span.end);
                    let kind = match op {
                        Op::Unary(u, _) => ExprKind::Unary(u, boxed(e)),
                        _ => ExprKind::Not(boxed(e)),
                    };
                    (Expr { kind, span }, h + 1)
                }
                Op::Binary(b @ (BinaryOp::And | BinaryOp::Or), _) => {
                    let mut n = 2;
                    while ops
                        .last()
                        .is_some_and(|o| matches!(o, Op::Binary(x, _) if *x == b))
                    {
                        ops.pop();
                        n += 1;
                    }
                    let chain = operands.split_off(operands.len().saturating_sub(n));
                    let height = chain.iter().map(|c| c.1).max().unwrap_or(0);
                    let levels = usize::BITS - (chain.len().max(1) - 1).leading_zeros();
                    let exprs = chain.into_iter().map(|c| c.0).collect();
                    let e = balance(exprs, b).ok_or(Fail::Syntax)?;
                    (e, height + levels as usize)
                }
                Op::Binary(b, _) => {
                    let (right, hr) = operands.pop().ok_or(Fail::Syntax)?;
                    let (left, hl) = operands.pop().ok_or(Fail::Syntax)?;
                    let span = left.span.to(right.span);
                    let kind = ExprKind::Binary(boxed(left), b, boxed(right));
                    (Expr { kind, span }, hl.max(hr) + 1)
                }
            };
            self.grow(height)?;
            operands.push((expr, height));
        }
        Ok(())
    }

    fn predicate_follows(&self) -> bool {
        if self.forced_alias() {
            return false;
        }
        let negated = self.kw_at(0, "NOT") || self.sym_at(0, Sym::Bang);
        self.any_kw_at(
            usize::from(negated),
            &["BETWEEN", "IN", "LIKE", "ILIKE", "RLIKE", "REGEXP"],
        ) || (!negated && self.kw_at(0, "IS"))
    }

    /// The predicate after `expr` (of `height`).
    #[inline(never)]
    fn predicate(&mut self, expr: Expr, mut height: usize) -> PR<(Expr, usize)> {
        let start = expr.span.start;
        let op_start = self.start();
        let negated = !self.kw_at(0, "IS") && (self.kw_at(0, "NOT") || self.sym_at(0, Sym::Bang));
        self.block_bang(0);
        self.pos += usize::from(negated);
        let expr = boxed(expr);
        let kind = if self.eat_kw("BETWEEN") {
            let low = self.pred_value(&mut height)?;
            self.expect_kw("AND")?;
            let high = self.pred_value(&mut height)?;
            ExprKind::Between {
                expr,
                low,
                high,
                negated,
                op: Span::default(),
            }
        } else if self.eat_kw("IN") {
            self.expect_sym(Sym::LParen)?;
            // `IN ((SELECT 1), 2)` is a list: a query that does not end at
            // `)` is retried as a list (failed queries are memoized).
            let save = self.pos;
            let mut query = None;
            if self.query_follows(0) {
                let nested = self.sym_at(0, Sym::LParen);
                match self.query() {
                    Ok(q) if self.sym_at(0, Sym::RParen) => query = Some(q),
                    // A query that starts with `SELECT` is committed to.
                    Ok(_) if !nested => {
                        self.expect_closing(Sym::RParen, Close::DropOrInsert)?;
                    }
                    Err(Fail::Fatal(e)) => return Err(Fail::Fatal(e)),
                    _ => self.pos = save,
                }
            }
            let kind = match query {
                Some(q) => ExprKind::InSubquery {
                    expr,
                    query: Box::new(q),
                    negated,
                    op: Span::default(),
                },
                None => ExprKind::InList {
                    expr,
                    list: self.opt_expr_list()?,
                    negated,
                    op: Span::default(),
                },
            };
            let n = match &kind {
                ExprKind::InList { list, .. } => list.len(),
                _ => 0,
            };
            if n == 0 {
                self.expect_sym(Sym::RParen)?;
            } else {
                self.expect_closing(Sym::RParen, Close::List(n))?;
            }
            kind
        } else if self.eat_kw("RLIKE") || self.eat_kw("REGEXP") {
            let pattern = self.pred_value(&mut height)?;
            ExprKind::RLike {
                expr,
                pattern,
                negated,
            }
        } else if self.any_kw_at(0, &["LIKE", "ILIKE"]) {
            let case_insensitive = self.kw_at(0, "ILIKE");
            self.bump();
            let quantifier = [
                ("ANY", LikeQuantifier::Any),
                ("SOME", LikeQuantifier::Some),
                ("ALL", LikeQuantifier::All),
            ]
            .into_iter()
            .find_map(|(kw, q)| self.kw_at(0, kw).then_some(q));
            let quantified = quantifier.filter(|_| self.sym_at(1, Sym::LParen));
            let mut call = None;
            if let Some(quantifier) = quantified {
                let call_start = self.start();
                let name = self.keyword_ident();
                self.bump();
                let patterns = self.opt_expr_list()?;
                self.expect_sym(Sym::RParen)?;
                // `LIKE ANY ('a') ESCAPE 'x'`: Spark reads `ANY('a')` as a
                // call, the pattern of a plain `LIKE`.
                let continues =
                    self.kw_at(0, "ESCAPE") || self.infix_op().is_some_and(|(_, bp)| bp >= VALUE);
                if !continues || self.opts.enforce_reserved_keywords {
                    return self.finish_predicate(
                        ExprKind::LikeQuantified {
                            expr,
                            quantifier,
                            patterns,
                            negated,
                            case_insensitive,
                        },
                        start,
                        height,
                    );
                }
                let name = ObjectName {
                    span: name.span,
                    parts: vec![name],
                };
                let f = Self::call(name, patterns, self.span_from(call_start));
                call = Some(self.mk(ExprKind::Function(Box::new(f)), call_start));
            }
            {
                let pattern = match call {
                    Some(f) => {
                        let (e, h) = self.value_from(f)?;
                        height = height.max(h);
                        boxed(e)
                    }
                    None => self.pred_value(&mut height)?,
                };
                let escape = if self.eat_kw("ESCAPE") {
                    Some(self.string_lit().ok_or(Fail::Syntax)?)
                } else {
                    None
                };
                ExprKind::Like {
                    expr,
                    pattern,
                    escape,
                    negated,
                    case_insensitive,
                }
            }
        } else {
            self.expect_kw("IS")?;
            self.block_bang(0);
            let negated = self.eat_kw("NOT") || self.eat_sym(Sym::Bang);
            let truth = [
                ("TRUE", Truth::True),
                ("FALSE", Truth::False),
                ("UNKNOWN", Truth::Unknown),
            ]
            .into_iter()
            .find_map(|(kw, t)| self.kw_at(0, kw).then_some(t));
            if self.eat_kw("NULL") {
                ExprKind::IsNull { expr, negated }
            } else if let Some(truth) = truth {
                self.bump();
                ExprKind::IsTruth {
                    expr,
                    truth,
                    negated,
                }
            } else {
                self.expect_kw("DISTINCT")?;
                self.expect_kw("FROM")?;
                let right = self.pred_value(&mut height)?;
                ExprKind::IsDistinctFrom {
                    left: expr,
                    right,
                    negated,
                }
            }
        };
        let (mut e, height) = self.finish_predicate(kind, start, height)?;
        if let ExprKind::Between { op, .. }
        | ExprKind::InList { op, .. }
        | ExprKind::InSubquery { op, .. } = &mut e.kind
        {
            *op = Span::new(op_start, e.span.end);
        }
        Ok((e, height))
    }

    /// A predicate operand (`valueExpression`), raising `height` to its.
    fn pred_value(&mut self, height: &mut usize) -> PR<Box<Expr>> {
        let (e, h) = self.value_expr()?;
        *height = (*height).max(h);
        Ok(boxed(e))
    }

    fn finish_predicate(
        &mut self,
        kind: ExprKind,
        start: usize,
        height: usize,
    ) -> PR<(Expr, usize)> {
        self.grow(height + 1)?;
        Ok((self.mk(kind, start), height + 1))
    }

    /// Spark's `blockBang`: `!` in place of `NOT` inside a predicate (`a !
    /// IN (1)`, `a IS ! NULL`) is an error unless
    /// `spark.sql.legacy.bangEqualsNot`.
    fn block_bang(&mut self, n: usize) {
        if let Some(t) = self.tok(n).filter(|t| t.kind == TokenKind::Sym(Sym::Bang))
            && !self.opts.legacy_bang_equals_not
        {
            self.defer(crate::error::bang_equals_not(t.span));
        }
    }

    /// The value expression that starts with the parsed operand `first`,
    /// one level deeper, with its height below the current depth.
    fn value_from(&mut self, first: Expr) -> PR<(Expr, usize)> {
        self.enter()?;
        let outer = self.peak;
        self.peak = self.depth + 1;
        let start = first.span.start;
        let r = self.postfix(first, start).and_then(|e| {
            let height = self.peak - self.depth;
            self.climb_from(VALUE, Some((e, height)))
        });
        let height = self.peak + 1 - self.depth;
        self.peak = self.peak.max(outer);
        self.depth -= 1;
        r.map(|e| (e, height))
    }

    /// `[expr, ...]` before a `)`.
    fn opt_expr_list(&mut self) -> PR<Vec<Expr>> {
        if self.sym_at(0, Sym::RParen) {
            Ok(vec![])
        } else {
            self.comma_sep(Self::expr)
        }
    }

    fn infix_op(&self) -> Option<(BinaryOp, u8)> {
        use BinaryOp as B;
        if self.forced_alias() {
            return None;
        }
        Some(match self.kind(0)? {
            TokenKind::Sym(s) => match s {
                Sym::Eq => (B::Eq, VALUE),
                Sym::Neq => (B::NotEq, VALUE),
                Sym::Lt => (B::Lt, VALUE),
                Sym::Le => (B::LtEq, VALUE),
                Sym::Gt => (B::Gt, VALUE),
                Sym::Ge => (B::GtEq, VALUE),
                Sym::NullSafeEq => (B::NullSafeEq, VALUE),
                Sym::Pipe if self.single_pipe_word_at(1) => return None,
                Sym::Pipe => (B::BitOr, 6),
                Sym::Caret => (B::BitXor, 7),
                Sym::Amp => (B::BitAnd, 8),
                Sym::Shl => (B::ShiftLeft, 9),
                Sym::Shr => (B::ShiftRight, 9),
                Sym::Shru => (B::ShiftRightUnsigned, 9),
                Sym::Plus => (B::Plus, 10),
                Sym::Minus => (B::Minus, 10),
                Sym::Concat => (B::Concat, 10),
                Sym::Star => (B::Multiply, 11),
                Sym::Slash => (B::Divide, 11),
                Sym::Percent => (B::Modulo, 11),
                _ => return None,
            },
            TokenKind::Word if self.kw_at(0, "DIV") => (B::IntegerDivide, 11),
            TokenKind::Word if self.kw_at(0, "AND") => (B::And, AND),
            TokenKind::Word if self.kw_at(0, "OR") => (B::Or, OR),
            _ => return None,
        })
    }

    /// A primary with its postfix operators, and the levels its tree
    /// reaches below the current depth.
    fn operand(&mut self) -> PR<(Expr, usize)> {
        let outer = self.peak;
        self.peak = self.depth;
        let r = self.primary_expr();
        let height = self.peak - self.depth;
        self.peak = self.peak.max(outer);
        r.map(|e| (e, height))
    }

    /// `primaryExpression` (a negative number literal included) with
    /// `[index]`, `.field` and `::type` after it.
    pub(super) fn primary_expr(&mut self) -> PR<Expr> {
        let start = self.start();
        let e = match self.kind(1) {
            Some(TokenKind::Number(kind)) if self.sym_at(0, Sym::Minus) => {
                // `number: MINUS? INTEGER_VALUE | ...`: a negative literal.
                self.bump();
                let lit = self.number(kind, true);
                self.mk(ExprKind::Literal(lit), start)
            }
            _ => self.primary()?,
        };
        self.postfix(e, start)
    }

    /// Spark's `constant` or `DEFAULT` (the value of a `PARTITION (key = value)`): `NULL`, a parameter marker, an
    /// interval, a typed literal, a number (negative included), a boolean or a string. Anything else is a
    /// syntax error at its first token, as ANTLR reports it; operators after a constant fail at the
    /// operator, in the caller.
    pub(super) fn constant_or_default(&mut self) -> PR<Expr> {
        let start = self.start();
        let word = |p: &Self, w: &str| p.kw_at(0, w);
        let ok = match self.kind(0) {
            Some(TokenKind::Number(_) | TokenKind::String | TokenKind::Sym(Sym::Question)) => true,
            Some(TokenKind::DoubleQuoted) => !self.opts.double_quoted_identifiers,
            Some(TokenKind::Sym(Sym::Minus)) => matches!(self.kind(1), Some(TokenKind::Number(_))),
            Some(TokenKind::Sym(Sym::Colon)) => {
                matches!(self.kind(1), Some(TokenKind::Word | TokenKind::QuotedIdent))
            }
            Some(TokenKind::Word) => {
                word(self, "NULL")
                    || word(self, "TRUE")
                    || word(self, "FALSE")
                    || (word(self, "INTERVAL") && self.interval_follows())
                    // `identifier EQ DEFAULT`.
                    || (word(self, "DEFAULT")
                        && (self.sym_at(1, Sym::Comma) || self.sym_at(1, Sym::RParen)))
                    // `literalType singleStringLitWithoutMarker`.
                    || self.single_string_at(1)
            }
            _ => false,
        };
        if !ok {
            return self.fail();
        }
        if let Some(TokenKind::Number(kind)) = self.kind(1)
            && self.sym_at(0, Sym::Minus)
        {
            self.bump();
            let lit = self.number(kind, true);
            return Ok(self.mk(ExprKind::Literal(lit), start));
        }
        self.primary()
    }

    /// `:path` after a variant: `name`, `['key']` or `[0]`, then `.name`,
    /// `['key']`, `[0]` or `[name]` parts.
    #[inline(never)]
    fn variant_path(&mut self) -> PR<VariantPath> {
        use VariantPathPartKind as K;
        let start = self.start();
        self.expect_sym(Sym::Colon)?;
        let mut parts = vec![];
        loop {
            let begin = self.start();
            let first = parts.is_empty();
            let kind = if first && self.is_ident_at(0, true) || !first && self.eat_sym(Sym::Dot) {
                K::Field(self.any_ident()?)
            } else if self.eat_sym(Sym::LBracket) {
                let kind = if self.single_string_at(0) {
                    K::Key(self.string_lit().unwrap_or_default())
                } else if self.kind(0) == Some(TokenKind::Number(NumKind::Int)) {
                    let text = self.text(0).to_owned();
                    self.bump();
                    K::Index(text)
                } else if !first && self.is_ident_at(0, true) {
                    K::Name(self.any_ident()?)
                } else {
                    return self.fail();
                };
                self.expect_sym(Sym::RBracket)?;
                kind
            } else if first {
                return self.fail();
            } else {
                break;
            };
            parts.push(VariantPathPart {
                kind,
                span: self.span_from(begin),
            });
        }
        Ok(VariantPath {
            parts,
            span: self.span_from(start),
        })
    }

    /// Whether the `COLLATE` at offset `n` starts a `collateClause` (Spark 4.x) rather than
    /// naming the select item `collate`. ANTLR takes the clause when its reading can finish
    /// the statement, else the alias (Spark 4.2.0 run): `1 collate`, `1 collate, 2`,
    /// `1 collate FROM VALUES (1) AS t(a)`, `1 collate ORDER BY 1`, `1 collate LIMIT 1` and
    /// `1 collate UNION SELECT 2` are aliases; `'a' collate utf8_lcase`, `a collate FROM t2`
    /// (collation `FROM`, alias `t2`), `1 collate WHERE true` and `'a' collate from` are
    /// clauses. Only a keyword the rest of a select may start with is in doubt as the name;
    /// the clause reading then finishes when an optional alias and the item's end (or a
    /// clause) follow the name. Spark 3.5 has no `collateClause`: there `COLLATE` is a word.
    pub(super) fn collate_clause_at(&self, n: usize) -> bool {
        let tail_at = |n: usize| self.clause_tail_at(n);
        if self.opts.spark_3_5_grammar || !self.kw_at(n, "COLLATE") || self.item_end_at(n + 1) {
            return false;
        }
        if !tail_at(n + 1) {
            return true;
        }
        let k = n + 2;
        let alias =
            matches!(self.kind(k), Some(TokenKind::Word | TokenKind::QuotedIdent)) && !tail_at(k);
        self.item_end_at(k) || (alias && tail_at(k + 1))
    }

    #[inline(never)]
    fn postfix(&mut self, mut e: Expr, start: usize) -> PR<Expr> {
        let mut height = self.peak - self.depth;
        loop {
            let kind = if self.eat_sym(Sym::LBracket) {
                let (index, h) = self.value_expr()?;
                self.expect_closing(Sym::RBracket, Close::DropOrInsert)?;
                height = height.max(h);
                ExprKind::Subscript(boxed(e), boxed(index))
            } else if self.sym_at(0, Sym::Dot) && self.is_ident_at(1, true) {
                self.bump();
                ExprKind::Field(boxed(e), self.any_ident()?)
            } else if self.collate_clause_at(0) {
                self.bump();
                ExprKind::Collate(boxed(e), self.table_name()?)
            } else if self.sym_at(0, Sym::Colon) {
                ExprKind::VariantGet(boxed(e), Box::new(self.variant_path()?))
            } else if self.eat_sym(Sym::DoubleColon) {
                let keyword = self.pos;
                let (data_type, h) = self.measured(Self::data_type)?;
                if data_type.is_complex() {
                    self.cast_types.push(keyword);
                }
                height = height.max(h);
                ExprKind::Cast {
                    expr: boxed(e),
                    data_type: Box::new(data_type),
                    try_cast: false,
                }
            } else {
                return Ok(e);
            };
            height += 1;
            self.grow(height)?;
            e = self.mk(kind, start);
        }
    }

    /// The named parameter marker `:name` at the cursor. Kept out of
    /// [`Self::primary`], whose frame every nesting level of an expression pays for.
    #[inline(never)]
    fn named_parameter(&mut self, start: usize) -> PR<Expr> {
        // ANTLR reads `:IDENTIFIER(` as the start of an identifier
        // clause and fails at its argument, not at the `(`.
        if self.kw_at(1, "IDENTIFIER") && self.sym_at(2, Sym::LParen) {
            self.pos += 3;
            return self.fail();
        }
        self.bump();
        let name = self.ident()?;
        Ok(self.mk(ExprKind::NamedParameter(Box::new(name)), start))
    }

    fn primary(&mut self) -> PR<Expr> {
        let start = self.start();
        let kind = match self.kind(0) {
            Some(TokenKind::Number(kind)) => self.number(kind, false),
            Some(TokenKind::String) => Literal::String(self.string_lit().unwrap_or_default()),
            Some(TokenKind::DoubleQuoted) if !self.opts.double_quoted_identifiers => {
                Literal::String(self.string_lit().unwrap_or_default())
            }
            Some(TokenKind::Sym(Sym::Question)) => {
                let ordinal = self.markers.partition_point(|&i| i < self.pos);
                self.bump();
                return Ok(self.mk(ExprKind::Parameter(ordinal), start));
            }
            Some(TokenKind::Sym(Sym::Colon))
                if matches!(self.kind(1), Some(TokenKind::Word | TokenKind::QuotedIdent)) =>
            {
                return self.named_parameter(start);
            }
            Some(TokenKind::Sym(Sym::Star)) => {
                self.bump();
                let except = self.star_except()?;
                return Ok(self.mk(
                    ExprKind::Wildcard {
                        qualifier: vec![],
                        except,
                        regex: None,
                    },
                    start,
                ));
            }
            Some(TokenKind::Sym(Sym::LParen)) => return self.paren_expr(),
            Some(TokenKind::Word | TokenKind::QuotedIdent | TokenKind::DoubleQuoted) => {
                return self.word_primary();
            }
            _ => return self.fail(),
        };
        Ok(self.mk(ExprKind::Literal(kind), start))
    }

    /// The number at the current token, consumed.
    #[inline(never)]
    fn number(&mut self, kind: NumKind, negative: bool) -> Literal {
        let raw = self.text(0);
        let suffix = match kind {
            NumKind::Long | NumKind::Short | NumKind::Byte | NumKind::Double | NumKind::Float => 1,
            NumKind::BigDecimal => 2,
            NumKind::Int | NumKind::Decimal | NumKind::Exponent => 0,
        };
        let digits = raw.get(..raw.len() - suffix).unwrap_or(raw);
        self.bump();
        Literal::Number {
            text: if negative {
                format!("-{digits}")
            } else {
                digits.to_owned()
            },
            kind,
        }
    }

    /// Adjacent string literals, concatenated (`stringLit`).
    #[inline(never)]
    pub(super) fn string_lit(&mut self) -> Option<String> {
        let mut out: Option<String> = None;
        while let Some(k @ (TokenKind::String | TokenKind::DoubleQuoted)) = self.kind(0) {
            if k == TokenKind::DoubleQuoted && self.opts.double_quoted_identifiers {
                break;
            }
            let s = unescape_string(
                self.text(0),
                !self.opts.escaped_string_literals,
                self.opts.consecutive_string_literals,
            );
            out.get_or_insert_with(String::new).push_str(&s);
            self.bump();
        }
        out
    }

    /// One string token, unescaped (a property key is a single `stringLit` token, so `'path' '/x'`
    /// is the key `path` and the value `/x`).
    pub(super) fn single_string(&mut self) -> Option<String> {
        if !self.single_string_at(0) {
            return None;
        }
        let s = unescape_string(
            self.text(0),
            !self.opts.escaped_string_literals,
            self.opts.consecutive_string_literals,
        );
        self.bump();
        Some(s)
    }

    /// One string token (`singleStringLitWithoutMarker`) at offset `n`.
    pub(super) fn single_string_at(&self, n: usize) -> bool {
        match self.kind(n) {
            Some(TokenKind::String) => true,
            Some(TokenKind::DoubleQuoted) => !self.opts.double_quoted_identifiers,
            _ => false,
        }
    }

    fn star_except(&mut self) -> PR<Vec<ObjectName>> {
        if self.kw_at(0, "EXCEPT") && self.sym_at(1, Sym::LParen) && !self.query_follows(1) {
            self.bump();
            self.paren_list(Self::object_name)
        } else {
            Ok(vec![])
        }
    }

    fn paren_expr(&mut self) -> PR<Expr> {
        let start = self.start();
        if let Some(e) = self.paren_lambda_or_query(start)? {
            return Ok(e);
        }
        self.expect_sym(Sym::LParen)?;
        let first = self.select_item()?;
        self.paren_tail(first, start)
    }

    /// `(x, y) -> body` or `(query)`, if one starts here.
    #[inline(never)]
    fn paren_lambda_or_query(&mut self, start: usize) -> PR<Option<Expr>> {
        let mut n = 1;
        while self.is_ident_at(n, true) && self.sym_at(n + 1, Sym::Comma) {
            n += 2;
        }
        if n > 1
            && self.is_ident_at(n, true)
            && self.sym_at(n + 1, Sym::RParen)
            && self.sym_at(n + 2, Sym::Arrow)
        {
            let params = self.paren_list(Self::any_ident)?;
            self.bump();
            let body = boxed(self.expr()?);
            return Ok(Some(self.mk(ExprKind::Lambda { params, body }, start)));
        }
        // `(SELECT 'a', 'b')` is also a row of the typed literal `SELECT 'a'`
        // and a string; ANTLR prefers the row constructor, which is listed
        // before the subquery.
        if !self.opts.enforce_reserved_keywords
            && self.kw_at(1, "SELECT")
            && self.single_string_at(2)
        {
            let at = self.checkpoint();
            self.bump();
            let item_start = self.start();
            let type_name = self.keyword_ident();
            let literal = self.typed_literal(type_name, item_start);
            if self.sym_at(0, Sym::Comma) {
                let first = SelectItem {
                    span: literal.span,
                    expr: literal,
                    alias: None,
                };
                match self.paren_tail(first, start) {
                    Ok(row) => {
                        self.commit(at);
                        return Ok(Some(row));
                    }
                    Err(Fail::Fatal(e)) => return Err(Fail::Fatal(e)),
                    Err(Fail::Syntax) => {}
                }
            }
            self.restore(at);
        }
        if self.query_follows(1) {
            let save = self.pos;
            self.bump();
            let nested = self.sym_at(0, Sym::LParen);
            match self.query() {
                Ok(q) if self.sym_at(0, Sym::RParen) || !nested => {
                    // `(SELECT ...` is committed to by ANTLR's prediction.
                    self.expect_closing(Sym::RParen, Close::DropOrInsert)?;
                    return Ok(Some(self.mk(ExprKind::Subquery(Box::new(q)), start)));
                }
                Err(Fail::Fatal(e)) => return Err(Fail::Fatal(e)),
                _ => self.pos = save,
            }
        }
        Ok(None)
    }

    /// `(expr)` or a row constructor `(a, b AS c)` after its first item.
    #[inline(never)]
    fn paren_tail(&mut self, first: SelectItem, start: usize) -> PR<Expr> {
        if !self.sym_at(0, Sym::Comma) {
            // `(a AS b)` is no expression: a row needs two items.
            if first.alias.is_some() {
                return self.fail();
            }
            self.expect_sym(Sym::RParen)?;
            return Ok(self.mk(ExprKind::Nested(boxed(first.expr)), start));
        }
        let mut items = vec![first];
        while self.eat_sym(Sym::Comma) {
            items.push(self.select_item()?);
        }
        self.expect_closing(Sym::RParen, Close::List(items.len()))?;
        Ok(self.mk(ExprKind::Row(items), start))
    }

    fn word_primary(&mut self) -> PR<Expr> {
        let start = self.start();
        // `typeName 'value'`, the type quoted or not (Spark rejects an
        // unknown or quoted type name when building the plan).
        let quoted_type = matches!(self.kind(0), Some(TokenKind::QuotedIdent))
            || (self.kind(0) == Some(TokenKind::DoubleQuoted)
                && self.opts.double_quoted_identifiers);
        if quoted_type && self.single_string_at(1) {
            let type_name = self.any_ident()?;
            return Ok(self.typed_literal(type_name, start));
        }
        if self.kw_at(0, "IDENTIFIER")
            && self.sym_at(1, Sym::LParen)
            && let Some(e) = self.identifier_call(start)?
        {
            return Ok(e);
        }
        // `x -> body`, also when `x` is a keyword that starts a primary
        // (`true -> true`, `current_date -> current_date - 1`).
        if self.sym_at(1, Sym::Arrow) && self.is_ident_at(0, true) {
            let params = vec![self.any_ident()?];
            self.bump();
            let body = boxed(self.expr()?);
            return Ok(self.mk(ExprKind::Lambda { params, body }, start));
        }
        let special = self.class(0) & PRIMARY_WORD != 0 || self.single_string_at(1);
        if self.kind(0) == Some(TokenKind::Word)
            && special
            && let Some(e) = self.keyword_primary(start)?
        {
            return Ok(e);
        }
        let mut parts = vec![];
        // `functionName`: any word (`and(a, b)`, `in(x, 1)`, `when(c, v)`;
        // Spark 4.3.0 run), or only `LEFT`, `RIGHT` and `FILTER` among the
        // reserved words when keywords are enforced (`any(x)` is then an
        // error, as in Spark).
        // An identifier needs none of the keyword checks below (they cost a
        // look-ahead per primary).
        let identifier = self.is_ident_at(0, false);
        let reserved_call = !identifier
            && self.kind(0) == Some(TokenKind::Word)
            && self.sym_at(1, Sym::LParen)
            && (!self.opts.enforce_reserved_keywords
                || self.any_kw_at(0, &["LEFT", "RIGHT", "FILTER"]));
        // `NOT` here, where no boolean expression may start, and a lone
        // `CASE` are columns, as ANTLR reads them (`1 + NOT a`).
        // A word that starts no primary of its own right after an operator
        // is a column whatever follows, as the operator needs an operand
        // (`1 + FROM range(1)` is `1 + from AS range`, then the `(` fails;
        // Spark 4.2.0, SQL-38).
        // After `AND`, `OR` or `LIKE` the same holds where the statement needs it: Spark takes this
        // reading when it parses to the end, an alias otherwise (`1 and FROM t` is `(1 AND from)
        // AS t`), so it is a retry of `run`.
        let forced_column = !identifier
            && !self.opts.enforce_reserved_keywords
            && self.class(0) & PRIMARY_WORD == 0
            && self.logical_operator_before();
        if forced_column && !self.force_column.contains(&self.pos) {
            self.column_candidates.push(self.pos);
        }
        let keyword_column = !identifier
            && !self.opts.enforce_reserved_keywords
            && (forced_column && self.force_column.contains(&self.pos)
                || self.kw_at(0, "NOT")
                || (self.kw_at(0, "CASE") && self.case_is_column())
                || (self.class(0) & PRIMARY_WORD == 0 && self.operator_before()));
        if !identifier && (reserved_call || keyword_column || self.reserved_column_here()) {
            parts.push(self.keyword_ident());
        } else {
            parts.push(self.ident()?);
        }
        while self.sym_at(0, Sym::Dot) {
            if self.sym_at(1, Sym::Star) {
                self.pos += 2;
                let except = self.star_except()?;
                let kind = ExprKind::Wildcard {
                    qualifier: parts,
                    except,
                    regex: None,
                };
                return Ok(self.mk(kind, start));
            }
            if !self.is_ident_at(1, true) {
                break;
            }
            self.bump();
            parts.push(self.any_ident()?);
        }
        if self.sym_at(0, Sym::LParen) {
            let name = ObjectName {
                span: self.span_from(start),
                parts,
            };
            return self.function_call(name, start);
        }
        // Under `spark.sql.parser.quotedRegexColumnNames` a backquoted name in a select item is a
        // regular expression over the column names (the last part; the rest is its table).
        if self.opts.quoted_regex_column_names
            && self.in_named > 0
            && parts.last().is_some_and(|p| p.quoted)
            && let Some(last) = parts.pop()
        {
            let kind = ExprKind::Wildcard {
                qualifier: parts,
                except: Vec::new(),
                regex: Some(last.value.into_boxed_str()),
            };
            return Ok(self.mk(kind, start));
        }
        Ok(self.mk(ExprKind::Column(parts), start))
    }

    /// `type_name` (consumed) followed by one string literal.
    fn typed_literal(&mut self, type_name: Ident, start: usize) -> Expr {
        let value = unescape_string(self.text(0), !self.opts.escaped_string_literals, false);
        self.bump();
        self.mk(
            ExprKind::Literal(Literal::Typed { type_name, value }),
            start,
        )
    }

    /// The current word as an identifier, whatever it is.
    pub(super) fn keyword_ident(&mut self) -> Ident {
        let span = self.tok(0).map_or_else(Span::default, |t| t.span);
        self.bump();
        Ident {
            value: span.text(self.src).to_owned(),
            quoted: false,
            span,
        }
    }

    /// Whether `word` is a `currentLike` keyword of the profile's grammar.
    pub(super) fn current_like(&self, word: &str) -> bool {
        CURRENT_LIKE.iter().any(|k| crate::keywords::is_kw(word, k))
            || (self.opts.spark_4_3 && crate::keywords::is_kw(word, CURRENT_LIKE_4_3))
    }

    /// Primaries that start with a keyword; `None` if the word is not one
    /// of them here.
    #[inline(never)]
    fn keyword_primary(&mut self, start: usize) -> PR<Option<Expr>> {
        let word = self.text(0);
        let call = self.sym_at(1, Sym::LParen) && self.current_like_alias != Some(self.pos);
        let is = |kw: &str| crate::keywords::is_kw(word, kw);
        let kind = if is("NULL") {
            self.bump();
            ExprKind::Literal(Literal::Null)
        } else if is("TRUE") || is("FALSE") {
            self.bump();
            ExprKind::Literal(Literal::Boolean(is("TRUE")))
        } else if is("CASE") && self.searched_case_may_be_column() {
            match self.searched_case_or_column()? {
                Some(kind) => kind,
                None => return Ok(None),
            }
        } else if is("CASE") && self.case_may_be_column() {
            match self.case_or_column()? {
                Some(kind) => kind,
                None => return Ok(None),
            }
        } else if is("CASE") && !self.case_is_column() {
            self.case_expr()?
        } else if (is("CAST") || is("TRY_CAST")) && call {
            self.pos += 2;
            let expr = boxed(self.expr()?);
            self.expect_kw("AS")?;
            let data_type = Box::new(self.data_type()?);
            // After a bare type keyword, ANTLR is still predicting the
            // type's optional parts: no recovery hint (see `extra_after_type`).
            // Spark 3.5 predicts without that rule and always recovers.
            if !self.opts.spark_3_5_grammar
                && self.bare_keyword_type(&data_type)
                && !self.continues_type(&data_type)
            {
                self.expect_sym(Sym::RParen)?;
            } else {
                self.expect_closing(Sym::RParen, Close::DropOrInsert)?;
            }
            ExprKind::Cast {
                expr,
                data_type,
                try_cast: is("TRY_CAST"),
            }
        } else if is("INTERVAL") && self.interval_follows() {
            ExprKind::Literal(self.interval()?)
        } else if self.single_string_at(1) && (self.class(0) & RESERVED_WORD == 0 || is("TIME")) {
            let type_name = self.keyword_ident();
            return Ok(Some(self.typed_literal(type_name, start)));
        } else if is("STRUCT") && call {
            self.pos += 2;
            let items = if self.sym_at(0, Sym::RParen) {
                vec![]
            } else {
                self.comma_sep(Self::select_item)?
            };
            self.expect_sym(Sym::RParen)?;
            ExprKind::Struct(items)
        } else if self.current_like(word) && !call {
            let id = self.keyword_ident();
            if self.opts.enforce_reserved_keywords || is("CURRENT_PATH") {
                let name = ObjectName {
                    span: id.span,
                    parts: vec![id],
                };
                ExprKind::Function(Box::new(Self::call(name, vec![], self.span_from(start))))
            } else {
                ExprKind::Column(vec![id])
            }
        } else if call {
            match self.special_call(start)? {
                Some(f) => ExprKind::Function(Box::new(f)),
                None => return Ok(None),
            }
        } else {
            return Ok(None);
        };
        Ok(Some(self.mk(kind, start)))
    }

    fn call(name: ObjectName, args: Vec<Expr>, span: Span) -> Function {
        Function {
            name,
            quantifier: None,
            args: args
                .into_iter()
                .map(|expr| FunctionArg {
                    name: None,
                    span: expr.span,
                    expr,
                })
                .collect(),
            within_group: vec![],
            filter: None,
            null_treatment: None,
            over: None,
            dynamic_name: None,
            span,
        }
    }

    /// Spark's special call syntax: `EXTRACT(f FROM x)`, `SUBSTRING(s FROM
    /// p [FOR l])`, `TRIM([BOTH | LEADING | TRAILING] [c] FROM s)`,
    /// `POSITION(a IN b)` and `OVERLAY(s PLACING r FROM p [FOR l])`, decided
    /// without backtracking: once the first argument is parsed, the token
    /// after it tells the special form from an ordinary call (which is then
    /// finished here). `None` (nothing consumed) is an ordinary call.
    #[inline(never)]
    fn special_call(&mut self, start: usize) -> PR<Option<Function>> {
        let word = self.text(0);
        let is = |kw: &str| crate::keywords::is_kw(word, kw);
        // `f()`, `f(x => 1)` and `f(DISTINCT ...)` are ordinary calls.
        if self.sym_at(2, Sym::RParen) || self.sym_at(3, Sym::FatArrow) || self.kw_at(2, "DISTINCT")
        {
            return Ok(None);
        }
        let extract = is("EXTRACT") && self.is_ident_at(2, true) && self.kw_at(3, "FROM");
        let trim_spec = is("TRIM")
            && (self.kw_at(2, "FROM")
                || self.any_kw_at(2, &["BOTH", "LEADING", "TRAILING"]) && !self.item_end_at(3));
        let keywords: &[&str] = if extract || trim_spec {
            &[]
        } else if is("TRIM") || is("SUBSTR") || is("SUBSTRING") {
            &["FROM"]
        } else if is("POSITION") {
            &["IN"]
        } else if is("OVERLAY") {
            &["PLACING"]
        } else {
            return Ok(None);
        };
        let (trim, overlay, position) = (is("TRIM"), is("OVERLAY"), is("POSITION"));
        let word = self.keyword_ident();
        self.bump();
        let mut name = word.value.to_ascii_lowercase();
        let mut args = vec![];
        if extract {
            let field = self.any_ident()?;
            args.push(Expr {
                span: field.span,
                kind: ExprKind::Keyword(field),
            });
            self.bump();
            args.push(self.value()?);
        } else if trim_spec {
            if self.eat_kw("LEADING") {
                name = "ltrim".to_owned();
            } else if self.eat_kw("TRAILING") {
                name = "rtrim".to_owned();
            } else {
                self.eat_kw("BOTH");
            }
            let trim = if self.kw_at(0, "FROM") {
                None
            } else {
                Some(self.value()?)
            };
            self.expect_kw("FROM")?;
            // Spark's order for the two-parameter call: trim string, then
            // source (`ltrim('x', s)`, not `btrim(s, 'x')`).
            args.extend(trim);
            args.push(self.value()?);
        } else {
            let (first, special) = self.first_arg(keywords)?;
            let mut name = ObjectName {
                span: word.span,
                parts: vec![word],
            };
            if !special {
                return self.call_rest(name, first, start).map(Some);
            }
            self.bump();
            let second = self.value()?;
            // `TRIM(c FROM s)` is `trim(c, s)`, as in Spark.
            args.extend([first, second]);
            if !trim {
                if overlay {
                    self.expect_kw("FROM")?;
                    args.push(self.value()?);
                }
                if !position && self.eat_kw("FOR") {
                    args.push(self.value()?);
                }
                // `substr(s FROM p [FOR l])` is `substring(s, p [, l])`:
                // the `FROM` form always prints as `substring`, while the
                // comma form keeps `substr` vs `substring` as written.
                if !overlay && !position {
                    name.parts[0].value = "substring".to_owned();
                } else if position {
                    // `position(s IN t)` is Spark's `StringLocate`, which the
                    // schema names `locate`; the comma form keeps `position`.
                    name.parts[0].value = "locate".to_owned();
                }
            }
            self.expect_sym(Sym::RParen)?;
            return Ok(Some(Self::call(name, args, self.span_from(start))));
        }
        self.expect_sym(Sym::RParen)?;
        let name = ObjectName {
            parts: vec![Ident {
                value: name,
                ..word
            }],
            span: word.span,
        };
        Ok(Some(Self::call(name, args, self.span_from(start))))
    }

    /// An ordinary call whose first argument `first` is parsed.
    fn call_rest(&mut self, name: ObjectName, first: Expr, start: usize) -> PR<Function> {
        let mut args = vec![FunctionArg {
            name: None,
            span: first.span,
            expr: first,
        }];
        if self.eat_sym(Sym::Comma) {
            args.extend(self.function_args(false)?);
        }
        self.call_tail(name, None, args, start)
    }

    // ---- function calls -------------------------------------------------

    /// The arguments of a call; `table_args` admits `TABLE(...)` ones, which
    /// only a table-valued function in a `FROM` clause takes.
    pub(super) fn function_args(&mut self, table_args: bool) -> PR<Vec<FunctionArg>> {
        if self.sym_at(0, Sym::RParen) {
            return Ok(vec![]);
        }
        self.comma_sep(|p| {
            let start = p.start();
            let name = if p.sym_at(1, Sym::FatArrow) && p.is_ident_at(0, true) {
                let name = p.any_ident()?;
                p.bump();
                Some(name)
            } else {
                None
            };
            let expr = if table_args && p.kw_at(0, "TABLE") {
                p.table_argument()?
            } else {
                p.expr()?
            };
            Ok(FunctionArg {
                name,
                expr,
                span: p.span_from(start),
            })
        })
    }

    /// `TABLE(name)`, `TABLE(query)` or the invalid `TABLE name`, with its
    /// partitioning.
    #[inline(never)]
    fn table_argument(&mut self) -> PR<Expr> {
        let start = self.start();
        self.expect_kw("TABLE")?;
        let unparenthesized = !self.sym_at(0, Sym::LParen);
        let source = if unparenthesized {
            TableArgumentSource::Table(self.ddl_name()?)
        } else {
            self.bump();
            let source = if self.query_follows(0) {
                TableArgumentSource::Query(Box::new(self.query()?))
            } else {
                TableArgumentSource::Table(self.ddl_name()?)
            };
            self.expect_sym(Sym::RParen)?;
            source
        };
        let partitioning = self.table_argument_partitioning()?;
        let arg = TableArgument {
            source,
            unparenthesized,
            partitioning,
            span: self.span_from(start),
        };
        Ok(self.mk(ExprKind::TableArgument(Box::new(arg)), start))
    }

    fn table_argument_partitioning(&mut self) -> PR<Option<TableArgumentPartitioning>> {
        let start = self.start();
        let mut p = TableArgumentPartitioning {
            single: false,
            distribute: false,
            partition_by: vec![],
            extra_partition: None,
            sort: false,
            order_by: vec![],
            extra_order: None,
            span: Span::default(),
        };
        if self.kw_at(0, "WITH") && self.kw_at(1, "SINGLE") && self.kw_at(2, "PARTITION") {
            self.pos += 3;
            p.single = true;
        } else if self.any_kw_at(0, &["PARTITION", "DISTRIBUTE"]) && self.kw_at(1, "BY") {
            p.distribute = self.kw_at(0, "DISTRIBUTE");
            self.pos += 2;
            (p.partition_by, p.extra_partition) = self.table_argument_list(Self::expr)?;
        } else {
            return Ok(None);
        }
        if self.any_kw_at(0, &["ORDER", "SORT"]) && self.kw_at(1, "BY") {
            p.sort = self.kw_at(0, "SORT");
            self.pos += 2;
            (p.order_by, p.extra_order) = self.table_argument_list(|p| p.sort_item(false))?;
        }
        p.span = self.span_from(start);
        Ok(Some(p))
    }

    /// `(item, ...)`, or one `item`; several unparenthesized items parse
    /// too, and the span of all but the first is returned for Spark's error.
    fn table_argument_list<T>(
        &mut self,
        mut item: impl FnMut(&mut Self) -> PR<T>,
    ) -> PR<(Vec<T>, Option<Span>)> {
        // `(a, b)` is the list unless it only starts an expression
        // (`(a + b) * 2`) or is a subquery. Decided from the token after
        // the matching `)`, so each level is parsed once (a retry as an
        // expression would double the work at every nesting level).
        if self.sym_at(0, Sym::LParen) && !self.any_kw_at(1, QUERY_START) {
            let close = self.closers[self.pos];
            if close != usize::MAX {
                let n = close + 1 - self.pos;
                if self.item_end_at(n) || self.any_kw_at(n, &["ORDER", "SORT"]) {
                    return Ok((self.paren_list(&mut item)?, None));
                }
            }
        }
        let mut items = vec![item(self)?];
        let mut extra = None;
        while self.eat_sym(Sym::Comma) {
            let begin = self.start();
            items.push(item(self)?);
            let span = self.span_from(begin);
            extra = Some(extra.map_or(span, |e: Span| e.to(span)));
        }
        Ok((items, extra))
    }

    /// `IDENTIFIER(expr)` where a function name may start: a call of the
    /// name it computes when `(` follows, else a call of the function
    /// `identifier`, which Spark reads as an identifier clause. `None` when
    /// the parentheses hold no single expression.
    #[inline(never)]
    fn identifier_call(&mut self, start: usize) -> PR<Option<Expr>> {
        let at = self.checkpoint();
        let word = self.tok(0).map_or_else(Span::default, |t| t.span);
        let dynamic = match self.identifier_name() {
            Ok(d) => d,
            Err(Fail::Fatal(e)) => return Err(Fail::Fatal(e)),
            Err(Fail::Syntax) => {
                self.restore(at);
                return Ok(None);
            }
        };
        self.commit(at);
        let name = self.identifier_word(word);
        if self.sym_at(0, Sym::LParen) {
            let mut e = self.function_call(name, start)?;
            if let ExprKind::Function(f) = &mut e.kind {
                f.dynamic_name = Some(dynamic);
            }
            return Ok(Some(e));
        }
        if let ExprKind::Literal(Literal::String(text)) = &dynamic.expr.kind {
            let _ = self.check_identifier_literal(text, dynamic.span, usize::MAX);
        }
        let span = self.span_from(start);
        let call = Self::call(name, vec![*dynamic.expr], span);
        Ok(Some(self.mk(ExprKind::Function(Box::new(call)), start)))
    }

    #[inline(never)]
    fn function_call(&mut self, name: ObjectName, start: usize) -> PR<Expr> {
        self.expect_sym(Sym::LParen)?;
        // `f(all)`, `f(distinct)` and `f(distinct, x)` pass the column
        // (keywords are identifiers unless enforced).
        let column_quantifier = !self.opts.enforce_reserved_keywords
            && self.any_kw_at(0, &["ALL", "DISTINCT"])
            && (self.sym_at(1, Sym::RParen) || self.sym_at(1, Sym::Comma));
        let quantifier =
            if (self.kw_at(0, "ALL") && self.sym_at(1, Sym::RParen)) || column_quantifier {
                None
            } else {
                self.set_quantifier()
            };
        let args = self.function_args(false)?;
        let f = self.call_tail(name, quantifier, args, start)?;
        Ok(self.mk(ExprKind::Function(Box::new(f)), start))
    }

    /// A call from `[IGNORE NULLS] )` after its arguments on.
    #[inline(never)]
    fn call_tail(
        &mut self,
        name: ObjectName,
        quantifier: Option<crate::ast::SetQuantifier>,
        mut args: Vec<FunctionArg>,
        start: usize,
    ) -> PR<Function> {
        let mut null_treatment = self.null_treatment();
        // ANTLR's recovery at a missing `)` (Spark 4.2.0 run, SQL-38 and its review): when every
        // argument is a bare one-part name or a literal and the last token is a word, it inserts
        // the `)` (`f(a`, `f(TRUE`, `f(a, b`: `: missing ')'`). An argument that is anything
        // more (`f(1 + a`, `f(a IS NULL`, `f(a.b`, `f(g(a)`) ends its prediction: alone it gives
        // no hint, beside another argument the end of input is extra (`f(a, 1 + b`,
        // `f(1 + a, b`: `: extra input end of input`), as after a comma list.
        let simple = |a: &FunctionArg| match &a.expr.kind {
            ExprKind::Column(parts) => parts.len() == 1,
            ExprKind::Literal(_) => true,
            _ => false,
        };
        let all_simple = args.iter().all(simple);
        let after_name = quantifier.is_none()
            && all_simple
            && self.pos > 0
            && self.toks.get(self.pos - 1).map(|t| t.kind) == Some(TokenKind::Word);
        let how = if after_name {
            Close::DropOrInsert
        } else if quantifier.is_none() && !all_simple && args.len() >= 2 {
            Close::List(args.len())
        } else {
            Close::Drop
        };
        self.expect_closing(Sym::RParen, how)?;
        let mut within_group = vec![];
        if self.kw_at(0, "WITHIN") && self.kw_at(1, "GROUP") {
            self.pos += 2;
            // Spark 3.5 reads `WITHIN GROUP` only after the bare `percentile_cont(p)` /
            // `percentile_disc(p)`: the keyword (not a quoted name), one positional argument,
            // no quantifier and no null treatment. After any other call `WITHIN` is an alias
            // and the `(` after `GROUP` is where its parse fails (a Spark 3.5.9 run).
            let percentile = name.parts.len() == 1
                && !name.parts[0].quoted
                && ["percentile_cont", "percentile_disc"]
                    .iter()
                    .any(|n| name.parts[0].value.eq_ignore_ascii_case(n))
                && quantifier.is_none()
                && null_treatment.is_none()
                && matches!(args.as_slice(), [arg] if arg.name.is_none() && !Self::boolean_form(&arg.expr));
            if self.opts.spark_3_5_grammar && !percentile {
                return self.fail();
            }
            self.expect_sym(Sym::LParen)?;
            self.expect_kw("ORDER")?;
            self.expect_kw("BY")?;
            within_group = if self.opts.spark_3_5_grammar {
                // One sort item, then `)`: at a `,` ANTLR inserts the `)` (`: missing ')'`).
                let item = self.sort_item(false)?;
                self.expect_closing(Sym::RParen, Close::DropOrInsert)?;
                vec![item]
            } else {
                let items = self.comma_sep(|p| p.sort_item(false))?;
                self.expect_sym(Sym::RParen)?;
                items
            };
        }
        let mut filter = None;
        if self.kw_at(0, "FILTER") && self.sym_at(1, Sym::LParen) {
            self.pos += 2;
            self.expect_kw("WHERE")?;
            filter = Some(boxed(self.expr()?));
            self.expect_sym(Sym::RParen)?;
        }
        // Spark 3.5's `percentile` rule has no null treatment: there `IGNORE` after the clause
        // is an alias and the parse fails at `NULLS` (a Spark 3.5.9 run).
        if !(self.opts.spark_3_5_grammar && !within_group.is_empty()) {
            null_treatment = null_treatment.or_else(|| self.null_treatment());
            // Nor does it take `WITHIN GROUP` after a null treatment: `WITHIN` is an alias there
            // and the parse fails at the `(` after `GROUP` (a Spark 3.5.9 run).
            if self.opts.spark_3_5_grammar
                && null_treatment.is_some()
                && self.kw_at(0, "WITHIN")
                && self.kw_at(1, "GROUP")
            {
                self.pos += 2;
                return self.fail();
            }
        }
        let over = if self.eat_kw("OVER") {
            Some(self.window_ref()?)
        } else {
            None
        };
        // `TIMESTAMPADD(unit, n, t)` / `TIMESTAMPDIFF(unit, a, b)`: the unit
        // is a keyword, not a column.
        let unit_call = name.parts.len() == 1
            && TIMESTAMP_UNIT_FUNCTIONS
                .iter()
                .any(|f| crate::keywords::is_kw(&name.parts[0].value, f));
        if let [unit, _, _] = args.as_mut_slice()
            && unit_call
            && unit.name.is_none()
            && let ExprKind::Column(parts) = &mut unit.expr.kind
            && let [id] = parts.as_mut_slice()
            && !id.quoted
            && DATETIME_UNITS
                .iter()
                .any(|u| crate::keywords::is_kw(&id.value, u))
        {
            let id = std::mem::replace(
                id,
                Ident {
                    value: String::new(),
                    quoted: false,
                    span: Span::default(),
                },
            );
            unit.expr.kind = ExprKind::Keyword(id);
        }
        Ok(Function {
            name,
            quantifier,
            args,
            within_group,
            filter,
            null_treatment,
            over,
            dynamic_name: None,
            span: self.span_from(start),
        })
    }

    fn null_treatment(&mut self) -> Option<NullTreatment> {
        if !self.kw_at(1, "NULLS") {
            return None;
        }
        let t = if self.kw_at(0, "IGNORE") {
            NullTreatment::Ignore
        } else if self.kw_at(0, "RESPECT") {
            NullTreatment::Respect
        } else {
            return None;
        };
        self.pos += 2;
        Some(t)
    }

    // ---- windows ----------------------------------------------------------

    /// `windowSpec`: `name`, `(name)` or `(definition)`.
    #[inline(never)]
    pub(super) fn window_ref(&mut self) -> PR<WindowRef> {
        if !self.sym_at(0, Sym::LParen) {
            return self.name_part(true).map(WindowRef::Named);
        }
        if self.is_ident_at(1, true)
            && self.sym_at(2, Sym::RParen)
            && !self.any_kw_at(1, &["PARTITION", "DISTRIBUTE", "CLUSTER", "ORDER", "SORT"])
        {
            self.bump();
            let name = self.name_part(true)?;
            self.bump();
            return Ok(WindowRef::Named(name));
        }
        let start = self.start();
        self.bump();
        let mut partition_by = vec![];
        let partitioning = [
            ("PARTITION", Partitioning::Partition),
            ("DISTRIBUTE", Partitioning::Distribute),
            ("CLUSTER", Partitioning::Cluster),
        ]
        .into_iter()
        .find_map(|(kw, p)| (self.kw_at(0, kw) && self.kw_at(1, "BY")).then_some(p));
        if partitioning.is_some() {
            self.pos += 2;
            partition_by = self.comma_sep(Self::expr)?;
        }
        let mut order_by = vec![];
        // `CLUSTER BY` is an alternative to `PARTITION BY ... ORDER BY`.
        if partitioning != Some(Partitioning::Cluster)
            && self.any_kw_at(0, &["ORDER", "SORT"])
            && self.kw_at(1, "BY")
        {
            self.pos += 2;
            order_by = self.comma_sep(|p| p.sort_item(false))?;
        }
        let frame = self.window_frame()?;
        self.expect_sym(Sym::RParen)?;
        Ok(WindowRef::Spec(Box::new(WindowSpec {
            partitioning,
            partition_by,
            order_by,
            frame,
            span: self.span_from(start),
        })))
    }

    fn window_frame(&mut self) -> PR<Option<WindowFrame>> {
        let start = self.start();
        let units = if self.eat_kw("ROWS") {
            FrameUnits::Rows
        } else if self.eat_kw("RANGE") {
            FrameUnits::Range
        } else {
            return Ok(None);
        };
        let between = self.eat_kw("BETWEEN");
        let first = self.frame_bound()?;
        let end = if between {
            self.expect_kw("AND")?;
            Some(self.frame_bound()?)
        } else {
            None
        };
        Ok(Some(WindowFrame {
            units,
            start: first,
            end,
            span: self.span_from(start),
        }))
    }

    fn frame_bound(&mut self) -> PR<FrameBound> {
        let start = self.start();
        let kind = if self.eat_kw("UNBOUNDED") {
            if self.eat_kw("PRECEDING") {
                FrameBoundKind::UnboundedPreceding
            } else {
                self.expect_kw("FOLLOWING")?;
                FrameBoundKind::UnboundedFollowing
            }
        } else if self.kw_at(0, "CURRENT") && self.kw_at(1, "ROW") {
            self.pos += 2;
            FrameBoundKind::CurrentRow
        } else {
            let e = self.expr()?;
            if self.eat_kw("PRECEDING") {
                FrameBoundKind::Preceding(e)
            } else {
                self.expect_kw("FOLLOWING")?;
                FrameBoundKind::Following(e)
            }
        };
        Ok(FrameBound {
            kind,
            span: self.span_from(start),
        })
    }

    // ---- intervals ----------------------------------------------------------

    /// `INTERVAL` followed by a value (`intervalValue`: an integer, a
    /// decimal or a string).
    /// A signed number with no unit after it is no interval: `interval - 1`
    /// is the column `interval` minus one, as Spark reads it (`INTERVAL` is
    /// not reserved even when keywords are enforced).
    fn interval_follows(&self) -> bool {
        let Some(len) = self.interval_value_len(1) else {
            return false;
        };
        let signed_number = (self.sym_at(1, Sym::Plus) || self.sym_at(1, Sym::Minus))
            && matches!(self.kind(2), Some(TokenKind::Number(_)));
        !signed_number || self.any_kw_at(1 + len, INTERVAL_UNITS)
    }

    /// `[+|-] (integer | decimal | string)` at offset `n`: its length in
    /// tokens.
    fn interval_value_len(&self, n: usize) -> Option<usize> {
        let sign = usize::from(self.sym_at(n, Sym::Plus) || self.sym_at(n, Sym::Minus));
        let number = matches!(
            self.kind(n + sign),
            Some(TokenKind::Number(NumKind::Int | NumKind::Decimal))
        );
        let mut len = sign + usize::from(number);
        if !number {
            while self.single_string_at(n + len) {
                len += 1;
            }
        }
        (len > sign).then_some(len)
    }

    fn interval_value(&mut self) -> PR<IntervalValue> {
        let start = self.start();
        let negative = self.sym_at(0, Sym::Minus);
        self.pos += usize::from(negative || self.sym_at(0, Sym::Plus));
        let (value, is_string) = match self.kind(0) {
            Some(TokenKind::Number(_)) => {
                let v = self.text(0).to_owned();
                self.bump();
                (v, false)
            }
            // `interval_follows` / `interval_value_len` checked the shape.
            _ => (self.string_lit().ok_or(Fail::Syntax)?, true),
        };
        Ok(IntervalValue {
            negative,
            value,
            is_string,
            span: self.span_from(start),
        })
    }

    fn interval_unit(&mut self) -> PR<String> {
        if !self.any_kw_at(0, INTERVAL_UNITS) {
            return self.fail();
        }
        let unit = self.text(0).to_ascii_lowercase();
        self.bump();
        Ok(unit)
    }

    /// `INTERVAL value unit [value unit ...]`, `INTERVAL value unit TO
    /// unit`, or the typed literal `INTERVAL 'text'`. A second interval
    /// after the first (Spark's `errorCapturing...Interval`) is kept as
    /// `trailing`.
    #[inline(never)]
    pub(super) fn interval(&mut self) -> PR<Literal> {
        let start = self.start();
        let keyword = self.keyword_ident();
        let single = self.interval_value_len(0) == Some(1) && self.single_string_at(0);
        if single && !self.any_kw_at(1, INTERVAL_UNITS) {
            let value = unescape_string(self.text(0), !self.opts.escaped_string_literals, false);
            self.bump();
            return Ok(Literal::Typed {
                type_name: keyword,
                value,
            });
        }
        let ranged = self.interval_range_at(0);
        let mut interval = self.interval_part(start)?;
        let trailing = if ranged {
            self.interval_range_at(0) || self.interval_group_at(0)
        } else {
            self.interval_range_at(0)
        };
        if trailing {
            let at = self.start();
            interval.trailing = Some(Box::new(self.interval_part(at)?));
        }
        interval.span = self.span_from(start);
        Ok(Literal::Interval(Box::new(interval)))
    }

    /// `value from TO to` at offset `n`.
    fn interval_range_at(&self, n: usize) -> bool {
        self.interval_value_len(n).is_some_and(|k| {
            self.any_kw_at(n + k, UNIT_TO_UNIT)
                && self.kw_at(n + k + 1, "TO")
                && self.any_kw_at(n + k + 2, UNIT_TO_UNIT)
        })
    }

    /// `value unit` at offset `n`.
    fn interval_group_at(&self, n: usize) -> bool {
        self.interval_value_len(n)
            .is_some_and(|k| self.any_kw_at(n + k, INTERVAL_UNITS))
    }

    /// One `value from TO to`, or `value unit` groups up to a range.
    fn interval_part(&mut self, start: usize) -> PR<Interval> {
        let mut units = vec![];
        let mut range = None;
        if self.interval_range_at(0) {
            let value = self.interval_value()?;
            let from = self.interval_unit()?;
            self.bump();
            range = Some((value, from, self.interval_unit()?));
        } else {
            loop {
                let value = self.interval_value()?;
                units.push((value, self.interval_unit()?));
                if !self.interval_group_at(0) || self.interval_range_at(0) {
                    break;
                }
            }
        }
        Ok(Interval {
            units,
            range,
            trailing: None,
            span: self.span_from(start),
        })
    }
}
