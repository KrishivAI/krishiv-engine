// SPDX-License-Identifier: Apache-2.0
//! `IDENTIFIER(expr)` in the name positions of a statement.
//!
//! Spark evaluates the constant string `expr` while it resolves the statement and uses the result as
//! the name. Here every clause is evaluated first, before the statement is parsed, and replaced in the
//! text by the identifier it names. Everything after that sees an ordinary statement: the access check
//! (`authorize_statement`) is made on the real names, which is why this cannot be left to the parser
//! (a dynamic name has no securable until it is evaluated).

use std::borrow::Cow;

use krishiv_common::error::{
    IdentifierTooManyNameParts, KrishivError, NotAConstantStringNotConstant,
    NotAConstantStringNull, NotAConstantStringWrongType,
};
use krishiv_plan::{Literal, SourceId};
use krishiv_sql::ast::{Expr, ExprKind, Span};
use krishiv_sql::lexer::{Sym, TokenKind, tokenize};
use krishiv_sql::{ParserOptions, parse_multipart_identifier, parse_named_expression};

use crate::command::padded_select;
use crate::session::{QueryEnv, Session};

/// Functions whose value can change between calls: not constant, as Spark's `foldable` sees them.
const NON_DETERMINISTIC: &[&str] = &[
    "rand",
    "random",
    "randn",
    "uuid",
    "shuffle",
    "monotonically_increasing_id",
    "spark_partition_id",
    "input_file_name",
];

/// Whether `sql` names its routine or session variable by `IDENTIFIER(`: `CREATE [OR REPLACE]
/// [TEMP[ORARY]] FUNCTION IDENTIFIER(`, `DROP [TEMP[ORARY]] FUNCTION [IF EXISTS] IDENTIFIER(`,
/// `DECLARE ... IDENTIFIER(` or `DROP TEMPORARY VARIABLE [IF EXISTS] IDENTIFIER(`. Those names are
/// identifier references (`IDENTIFIER(expression)`) in both modes.
fn names_by_reference(sql: &str) -> bool {
    let words: Vec<&str> = tokenize(sql)
        .into_iter()
        .filter(|t| !t.kind.is_trivia())
        .take(8)
        .filter_map(|t| sql.get(t.span.start..t.span.end))
        .collect();
    let at = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
    let clause_at = |i: usize| at(i, "IDENTIFIER") && at(i + 1, "(");
    // A session variable's name is an identifier reference too (Spark 4.2 `createVariable`,
    // `dropVariable`): `DECLARE [OR REPLACE] [VARIABLE | VAR] IDENTIFIER(` and
    // `DROP TEMPORARY {VARIABLE | VAR} [IF EXISTS] IDENTIFIER(`.
    if at(0, "DECLARE") {
        let mut k = 1;
        if at(k, "OR") && at(k + 1, "REPLACE") {
            k += 2;
        }
        if at(k, "VARIABLE") || at(k, "VAR") {
            k += 1;
        }
        return clause_at(k);
    }
    if at(0, "DROP") && at(1, "TEMPORARY") && (at(2, "VARIABLE") || at(2, "VAR")) {
        let k = if at(3, "IF") && at(4, "EXISTS") { 5 } else { 3 };
        return clause_at(k);
    }
    let Some(f) = words
        .iter()
        .position(|w| w.eq_ignore_ascii_case("FUNCTION"))
    else {
        return false;
    };
    (at(0, "CREATE") || at(0, "DROP")) && f < 6 && {
        // `IF [NOT] EXISTS` (CREATE has `IF NOT EXISTS`, DROP `IF EXISTS`).
        let name = if at(f + 1, "IF") && at(f + 2, "NOT") {
            f + 4
        } else if at(f + 1, "IF") {
            f + 3
        } else {
            f + 1
        };
        at(name, "IDENTIFIER") && at(name + 1, "(")
    }
}

/// A statement's text with its `IDENTIFIER(..)` clauses replaced by the names they evaluate to.
pub(crate) struct Substituted<'a> {
    /// The text the parser reads.
    pub(crate) text: Cow<'a, str>,
    /// The span in `text` of each substituted name, in order.
    pub(crate) spans: Vec<Span>,
    /// The clause each name replaced, as written (`IDENTIFIER('c1.c2')`), one per span.
    pub(crate) written: Vec<String>,
    /// Whether a clause was left as written because its name must be computed
    /// ([`Session::substitute_literal_clauses`]).
    pub(crate) computed: bool,
}

impl Session {
    /// `sql` with every `IDENTIFIER(expr)` replaced by the (quoted) identifier `expr` evaluates to.
    /// Text without the clause is returned as it is.
    pub(crate) async fn resolve_identifier_clauses<'a>(
        &self,
        sql: &'a str,
        options: &ParserOptions,
    ) -> Result<Cow<'a, str>, KrishivError> {
        Ok(self.substitute_identifier_clauses(sql, options).await?.text)
    }

    /// [`Self::resolve_identifier_clauses`] for the statement `env` runs: the spans of the
    /// substituted names go to `env.identifier_spans`, for [`Self::lower_identified`], and the
    /// clauses they replaced to `env.identifier_written`.
    pub(crate) async fn identifier_clauses_into<'a>(
        &self,
        sql: &'a str,
        env: &mut QueryEnv,
    ) -> Result<Cow<'a, str>, KrishivError> {
        let substituted = self.substitute_identifier_clauses(sql, &env.parser).await?;
        env.identifier_spans = substituted.spans.into();
        env.identifier_written = substituted.written.into();
        Ok(substituted.text)
    }

    /// The plan of the query statement `env` runs, its `IDENTIFIER(..)` columns marked.
    pub(crate) fn lower_identified(
        &self,
        query: &krishiv_sql::ast::Query,
        env: &QueryEnv,
        redacted: &krishiv_common::redact::RedactedSql,
    ) -> Result<krishiv_plan::Plan, KrishivError> {
        let cs = env.parser.case_sensitive;
        krishiv_sql::lower_identified(query, SourceId(0), cs, &env.identifier_spans)
            .map_err(|e| crate::session::sql_context(e.error, redacted, e.span.start, e.span.end))
    }

    /// [`Self::resolve_identifier_clauses`], with the span of each substituted name in the
    /// returned text (in order), for `krishiv_sql::lower_identified`, and the clause it replaced.
    pub(crate) async fn substitute_identifier_clauses<'a>(
        &self,
        sql: &'a str,
        options: &ParserOptions,
    ) -> Result<Substituted<'a>, KrishivError> {
        self.substitute_clauses(sql, options, false).await
    }

    /// [`Self::substitute_identifier_clauses`] for the clauses whose argument is a string literal. Nothing is
    /// evaluated: any other clause stays as written, and `computed` says so.
    pub(crate) async fn substitute_literal_clauses<'a>(
        &self,
        sql: &'a str,
        options: &ParserOptions,
    ) -> Result<Substituted<'a>, KrishivError> {
        self.substitute_clauses(sql, options, true).await
    }

    async fn substitute_clauses<'a>(
        &self,
        sql: &'a str,
        options: &ParserOptions,
        literals_only: bool,
    ) -> Result<Substituted<'a>, KrishivError> {
        let mut computed = false;
        let mut spans = Vec::new();
        let mut written = Vec::new();
        let unchanged = |spans, written, computed| Substituted {
            text: Cow::Borrowed(sql),
            spans,
            written,
            computed,
        };
        let legacy = options.legacy_identifier_clause;
        // The legacy mode reads `IDENTIFIER(expr)` as a function, which the grammar accepts only
        // where a table or an expression may stand: a statement that does not parse as written
        // (a column list, a rename target) keeps the parser's error.
        if legacy && !names_by_reference(sql) && krishiv_sql::parse_statement(sql, options).is_err()
        {
            return Ok(unchanged(spans, written, computed));
        }
        let tokens: Vec<_> = tokenize(sql)
            .into_iter()
            .filter(|t| !t.kind.is_trivia())
            .collect();
        // A script is left alone: its clauses may name locals, which only the interpreter can see.
        let word = |k: usize| {
            tokens
                .get(k)
                .and_then(|t| sql.get(t.span.start..t.span.end))
                .unwrap_or_default()
        };
        if word(0).eq_ignore_ascii_case("BEGIN")
            || (tokens
                .get(1)
                .is_some_and(|t| t.kind == TokenKind::Sym(Sym::Colon))
                && word(2).eq_ignore_ascii_case("BEGIN"))
        {
            return Ok(unchanged(spans, written, computed));
        }
        let mut out = String::new();
        let mut copied = 0;
        let mut i = 0;
        let mut in_hint = false;
        while i < tokens.len() {
            match tokens[i].kind {
                TokenKind::HintStart => in_hint = true,
                TokenKind::HintEnd => in_hint = false,
                _ => {}
            }
            let t = tokens[i];
            let is_clause = t.kind == TokenKind::Word
                && sql
                    .get(t.span.start..t.span.end)
                    .is_some_and(|w| w.eq_ignore_ascii_case("IDENTIFIER"))
                && tokens
                    .get(i + 1)
                    .is_some_and(|n| n.kind == TokenKind::Sym(Sym::LParen));
            // `:IDENTIFIER(...)` is a named parameter marker, not a clause.
            let after_colon = i > 0 && tokens[i - 1].kind == TokenKind::Sym(Sym::Colon);
            // Positions whose grammar takes a plain identifier or a keyword, never the clause
            // (hint arguments, `SHOW <scope> FUNCTIONS`, `EXTRACT(<field> FROM ...)`): the parser
            // refuses them, as Spark does.
            let prev = |n: usize| {
                i.checked_sub(n)
                    .map(word)
                    .filter(|w| !w.is_empty())
                    .unwrap_or_default()
            };
            let mut plain_position = in_hint
                || prev(1).eq_ignore_ascii_case("SHOW")
                || (prev(1) == "(" && prev(2).eq_ignore_ascii_case("EXTRACT"));
            // The legacy mode reads `IDENTIFIER(expr)` as a function: it names a whole table or
            // column, never a part of a dotted name, an alias or a `USING` column.
            if legacy {
                plain_position = plain_position
                    || prev(1) == "."
                    || prev(1).eq_ignore_ascii_case("AS")
                    || (prev(1) == "(" && prev(2).eq_ignore_ascii_case("USING"))
                    // A unit is a keyword there: the call stays an unresolved routine.
                    || (prev(1) == "("
                        && ["TIMESTAMPADD", "TIMESTAMPDIFF"]
                            .iter()
                            .any(|f| prev(2).eq_ignore_ascii_case(f)));
            }
            if !is_clause || after_colon || plain_position {
                i += 1;
                continue;
            }
            // The matching `)`: the first token scanned is the `(`, so `depth` never underflows.
            let mut depth = 0_usize;
            let mut close = None;
            for (j, u) in tokens.iter().enumerate().skip(i + 1) {
                match u.kind {
                    TokenKind::Sym(Sym::LParen) => depth += 1,
                    TokenKind::Sym(Sym::RParen) => {
                        depth -= 1;
                        if depth == 0 {
                            close = Some(j);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            let Some(close) = close else {
                // Unbalanced: the parser reports it.
                break;
            };
            // Nothing between the brackets: left to the parser to refuse.
            if close <= i + 2 {
                i = close + 1;
                continue;
            }
            let dotted = tokens
                .get(close + 1)
                .is_some_and(|n| n.kind == TokenKind::Sym(Sym::Dot));
            // An identifier literal followed by `.` is left to the parser: it is the first part
            // of a dotted name where a name stands, but in an expression a column whose field
            // is taken (`IDENTIFIER('t').c1` is `t`'s field `c1`, never the column `t.c1`),
            // which the substituted text could not tell apart.
            // A run of string literals is one literal (`'ta' 'b'`).
            let literal = tokens
                .get(i + 2..close)
                .is_some_and(|run| run.iter().all(|t| t.kind == TokenKind::String));
            if dotted && (legacy || literal) {
                i = close + 1;
                continue;
            }
            let last = tokens[close];
            let inner_start = tokens[i + 2].span.start;
            let inner_end = tokens[close - 1].span.end;
            let inner = sql.get(inner_start..inner_end).unwrap_or_default();
            if inner.trim().is_empty() {
                i = close + 1;
                continue;
            }
            if literals_only && is_computed(inner, options) {
                computed = true;
                i = close + 1;
                continue;
            }
            let Some((name, parts)) = self.identifier_of(inner, options).await? else {
                i = close + 1;
                continue;
            };
            // An alias, a window name or a column of an alias's column list is one part.
            if parts > 1
                && (prev(1).eq_ignore_ascii_case("AS")
                    || prev(1).eq_ignore_ascii_case("OVER")
                    || in_alias_column_list(&tokens, sql, i))
            {
                return Err(IdentifierTooManyNameParts {
                    identifier: name,
                    limit: "1".to_owned(),
                }
                .into());
            }
            out.push_str(sql.get(copied..t.span.start).unwrap_or_default());
            spans.push(Span::new(out.len(), out.len() + name.len()));
            written.push(
                sql.get(t.span.start..last.span.end)
                    .unwrap_or_default()
                    .to_owned(),
            );
            out.push_str(&name);
            copied = last.span.end;
            i = close + 1;
        }
        if copied == 0 {
            return Ok(unchanged(spans, written, computed));
        }
        out.push_str(sql.get(copied..).unwrap_or_default());
        Ok(Substituted {
            text: Cow::Owned(out),
            spans,
            written,
            computed,
        })
    }

    /// The identifier the constant string expression `inner` names, quoted part by part.
    async fn identifier_of(
        &self,
        inner: &str,
        options: &ParserOptions,
    ) -> Result<Option<(String, usize)>, KrishivError> {
        let name = || "IDENTIFIER".to_owned();
        // Not an expression (`CREATE TABLE identifier (a INT)`): a plain name, left to the parser.
        let item = match parse_named_expression(inner, options) {
            Ok(item) if item.alias.is_none() => item,
            _ => return Ok(None),
        };
        if !is_constant(&item.expr) {
            return Err(NotAConstantStringNotConstant {
                name: name(),
                expr: inner.trim().to_owned(),
            }
            .into());
        }
        // A string literal names itself: nothing is run (a check of the statement's kind must not
        // execute a query, nor leave a `system.queries` row).
        let text = if let ExprKind::Literal(krishiv_sql::ast::Literal::String(s)) = &item.expr.kind
        {
            s.clone()
        } else {
            let redacted = krishiv_sql::redact_sql(inner);
            let select = padded_select("SELECT ", inner, 0, "");
            let span = krishiv_sql::ast::Span::new(0, inner.len());
            let (data_type, value) = self
                .eval_variable_value(&select, &redacted, span, span)
                .await?;
            match value {
                Literal::String(s) => s,
                Literal::Null(_) => {
                    return Err(NotAConstantStringNull {
                        name: name(),
                        expr: inner.trim().to_owned(),
                    }
                    .into());
                }
                _ => {
                    return Err(NotAConstantStringWrongType {
                        name: name(),
                        expr: inner.trim().to_owned(),
                        data_type: data_type.simple_string(),
                    }
                    .into());
                }
            }
        };
        let parsed = parse_multipart_identifier(&text, options).map_err(|e| e.error)?;
        let name = parsed
            .parts
            .iter()
            .map(|p| format!("`{}`", p.value.replace('`', "``")))
            .collect::<Vec<_>>()
            .join(".");
        Ok(Some((name, parsed.parts.len())))
    }
}

/// Whether `inner` is an expression other than a string literal.
fn is_computed(inner: &str, options: &ParserOptions) -> bool {
    parse_named_expression(inner, options).is_ok_and(|item| {
        item.alias.is_none()
            && !matches!(
                item.expr.kind,
                ExprKind::Literal(krishiv_sql::ast::Literal::String(_))
            )
    })
}

/// Whether the clause starting at token `i` is an item of the column list of an alias
/// (`AS t(a, IDENTIFIER(..))`, `AS IDENTIFIER(..)(IDENTIFIER(..))`), where each name is one part.
fn in_alias_column_list(tokens: &[krishiv_sql::lexer::Token], sql: &str, i: usize) -> bool {
    let is = |k: usize, s: Sym| tokens.get(k).is_some_and(|t| t.kind == TokenKind::Sym(s));
    let is_word = |k: usize, w: &str| {
        tokens.get(k).is_some_and(|t| {
            t.kind == TokenKind::Word
                && sql
                    .get(t.span.start..t.span.end)
                    .is_some_and(|x| x.eq_ignore_ascii_case(w))
        })
    };
    // The `(` that opens the list: back over the earlier items at depth 0.
    let mut depth = 0_usize;
    let mut k = i;
    let open = loop {
        let Some(j) = k.checked_sub(1) else {
            return false;
        };
        k = j;
        if is(k, Sym::RParen) {
            depth += 1;
        } else if is(k, Sym::LParen) {
            if depth == 0 {
                break k;
            }
            depth -= 1;
        }
    };
    let Some(before) = open.checked_sub(1) else {
        return false;
    };
    // `AS name (`
    if tokens
        .get(before)
        .is_some_and(|t| matches!(t.kind, TokenKind::Word | TokenKind::QuotedIdent))
        && before.checked_sub(1).is_some_and(|b| is_word(b, "AS"))
    {
        return true;
    }
    // A CTE's column list, `WITH t(<list>) AS (` or `.., t(<list>) AS (`: only a CTE is in CTE
    // position (after `WITH`/`RECURSIVE`, or after the previous CTE's `AS (..)` body). A call
    // followed by a multi-column alias, `explode(..) AS (k, v)`, has the same tokens after it.
    if tokens
        .get(before)
        .is_some_and(|t| matches!(t.kind, TokenKind::Word | TokenKind::QuotedIdent))
        && is(close_of(tokens, open), Sym::RParen)
        && is_word(close_of(tokens, open) + 1, "AS")
        && is(close_of(tokens, open) + 2, Sym::LParen)
        && before
            .checked_sub(1)
            .is_some_and(|b| in_cte_position(tokens, sql, b))
    {
        return true;
    }
    // An alias without `AS` after a row source: `VALUES (..) t(<list>)`.
    if tokens
        .get(before)
        .is_some_and(|t| matches!(t.kind, TokenKind::Word | TokenKind::QuotedIdent))
        && before
            .checked_sub(1)
            .is_some_and(|b| is(b, Sym::RParen) && opens_values_row(tokens, sql, b))
    {
        return true;
    }
    // `AS IDENTIFIER(...) (`: back to the clause's `(`.
    if !is(before, Sym::RParen) {
        return false;
    }
    let mut depth = 0_usize;
    let mut k = before + 1;
    while let Some(j) = k.checked_sub(1) {
        k = j;
        if is(k, Sym::RParen) {
            depth += 1;
        } else if is(k, Sym::LParen) {
            depth -= 1;
            if depth == 0 {
                return k >= 2 && is_word(k - 1, "IDENTIFIER") && is_word(k - 2, "AS");
            }
        }
    }
    false
}

/// Whether the token at `b` (just before a CTE's name) puts the name in CTE position.
fn in_cte_position(tokens: &[krishiv_sql::lexer::Token], sql: &str, b: usize) -> bool {
    let word = |i: usize, w: &str| {
        tokens.get(i).is_some_and(|t| {
            t.kind == TokenKind::Word
                && sql
                    .get(t.span.start..t.span.end)
                    .is_some_and(|x| x.eq_ignore_ascii_case(w))
        })
    };
    if word(b, "WITH") || word(b, "RECURSIVE") {
        return true;
    }
    // `, name(..) AS (` after a CTE: the comma follows the previous CTE's `AS (..)` body.
    let is_comma = tokens
        .get(b)
        .is_some_and(|t| t.kind == TokenKind::Sym(Sym::Comma));
    let Some(c) = b.checked_sub(1) else {
        return false;
    };
    is_comma
        && tokens
            .get(c)
            .is_some_and(|t| t.kind == TokenKind::Sym(Sym::RParen))
        && open_of(tokens, c)
            .and_then(|o| o.checked_sub(1))
            .is_some_and(|a| word(a, "AS"))
}

/// The index of the `)` closing the `(` at `open` (the end of the tokens if none).
fn close_of(tokens: &[krishiv_sql::lexer::Token], open: usize) -> usize {
    let mut depth = 0_usize;
    for (k, t) in tokens.iter().enumerate().skip(open) {
        match t.kind {
            TokenKind::Sym(Sym::LParen) => depth += 1,
            TokenKind::Sym(Sym::RParen) => {
                depth -= 1;
                if depth == 0 {
                    return k;
                }
            }
            _ => {}
        }
    }
    tokens.len()
}

/// The index of the `(` matching the `)` at `close`.
fn open_of(tokens: &[krishiv_sql::lexer::Token], close: usize) -> Option<usize> {
    let mut depth = 0_usize;
    let mut k = close + 1;
    while let Some(j) = k.checked_sub(1) {
        k = j;
        match tokens.get(k).map(|t| t.kind) {
            Some(TokenKind::Sym(Sym::RParen)) => depth += 1,
            Some(TokenKind::Sym(Sym::LParen)) => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(k);
                }
            }
            _ => {}
        }
    }
    None
}

/// Whether the `)` at `close` ends a `VALUES (..)` row list: `VALUES (1), (2)`, every row a
/// parenthesised group joined by commas back to the `VALUES` keyword.
fn opens_values_row(tokens: &[krishiv_sql::lexer::Token], sql: &str, close: usize) -> bool {
    let mut close = close;
    loop {
        let Some(open) = open_of(tokens, close) else {
            return false;
        };
        let Some(b) = open.checked_sub(1) else {
            return false;
        };
        let Some(t) = tokens.get(b) else {
            return false;
        };
        match t.kind {
            TokenKind::Sym(Sym::Comma) => match b.checked_sub(1) {
                Some(c)
                    if tokens
                        .get(c)
                        .is_some_and(|t| t.kind == TokenKind::Sym(Sym::RParen)) =>
                {
                    close = c;
                }
                _ => return false,
            },
            TokenKind::Word => {
                return sql
                    .get(t.span.start..t.span.end)
                    .is_some_and(|x| x.eq_ignore_ascii_case("VALUES"));
            }
            _ => return false,
        }
    }
}

/// Whether the expression is constant for `IDENTIFIER`: no column, subquery or non-deterministic
/// function (a session variable is a bare name, so a bare name is allowed; evaluating it decides).
fn is_constant(e: &Expr) -> bool {
    match &e.kind {
        ExprKind::Subquery(_) | ExprKind::Exists(_) | ExprKind::InSubquery { .. } => return false,
        ExprKind::Function(f) => {
            let non_det = f.name.parts.last().is_some_and(|p| {
                NON_DETERMINISTIC
                    .iter()
                    .any(|n| p.value.eq_ignore_ascii_case(n))
            });
            if non_det {
                return false;
            }
        }
        _ => {}
    }
    let mut constant = true;
    e.for_each_child(&mut |c| constant = constant && is_constant(c));
    constant
}

/// The spans of `ids` inside `outer`, moved to start at `outer`'s start: the substituted names of
/// a statement's query, relative to the query's own text (a stored view's).
pub(crate) fn spans_within(
    ids: &[krishiv_sql::ast::Span],
    outer: krishiv_sql::ast::Span,
) -> Vec<krishiv_sql::ast::Span> {
    ids.iter()
        .filter(|s| s.start >= outer.start && s.end <= outer.end)
        .map(|s| krishiv_sql::ast::Span::new(s.start - outer.start, s.end - outer.start))
        .collect()
}

/// The text of `outer` in `sql`, the statement the session substituted, as it was written: each
/// substituted name inside it (`ids`) put back as the `IDENTIFIER(..)` clause it replaced
/// (`written`). Spark keeps a view's text as written (`View Text`, `SHOW CREATE TABLE`). Without
/// the clauses (a statement the session built itself) the substituted text is returned.
pub(crate) fn written_within(sql: &str, ids: &[Span], written: &[String], outer: Span) -> String {
    let text = |a: usize, b: usize| sql.get(a..b).unwrap_or_default();
    if ids.len() != written.len() {
        return text(outer.start, outer.end).to_owned();
    }
    let mut out = String::new();
    let mut copied = outer.start;
    for (span, clause) in ids.iter().zip(written) {
        if span.start >= outer.start && span.end <= outer.end {
            out.push_str(text(copied, span.start));
            out.push_str(clause);
            copied = span.end;
        }
    }
    out.push_str(text(copied, outer.end));
    out
}
