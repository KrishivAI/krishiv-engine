// SPDX-License-Identifier: Apache-2.0
//! Checking a text of several statements, as an editor does: where each statement is, and the
//! error of each one Spark's parser would refuse. Nothing is analysed or run.

use std::ops::Range;

use crate::keywords::is_kw;
use crate::lexer::{Sym, Token, TokenKind, tokenize};
use crate::parser::{ends_operand, nesting_bound};
use crate::{ParserOptions, parse_statement};

/// The error of one statement of a text, with its place in the whole text.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TextError {
    /// Spark's error class (`PARSE_SYNTAX_ERROR`).
    pub error_class: &'static str,
    /// The SQLSTATE of the class.
    pub sql_state: Option<&'static str>,
    /// The message, without the class and the place.
    pub message: String,
    /// The bytes the error is about; empty where the statement ends too early.
    pub bytes: Range<usize>,
    /// The same place in UTF-16 code units, as JavaScript strings count.
    pub utf16: Range<usize>,
    /// The line it starts on, from 1.
    pub line: usize,
    /// The characters before it on that line (Spark's `pos`, from 0).
    pub column: usize,
}

/// Parses every statement of `sql` and returns the errors in the order of the text, at most one
/// per statement. Empty statements (`;;`, only comments) are no error.
///
/// ```
/// use krishiv_sql::{ParserOptions, check_text};
///
/// let errors = check_text("SELECT 1;\nSELEC 2;\nSELECT 3", &ParserOptions::default());
/// assert_eq!(errors.len(), 1);
/// assert_eq!(errors[0].error_class, "PARSE_SYNTAX_ERROR");
/// assert_eq!((errors[0].line, errors[0].column), (2, 0));
/// ```
#[must_use]
pub fn check_text(sql: &str, options: &ParserOptions) -> Vec<TextError> {
    let mut place = Place::default();
    let mut out = Vec::new();
    for range in statement_ranges(sql) {
        let Err(e) = parse_statement(&sql[range.clone()], options) else {
            continue;
        };
        let start = sql.floor_char_boundary((range.start + e.span.start).min(range.end));
        let end = sql.ceil_char_boundary((range.start + e.span.end).clamp(start, range.end));
        place.advance(sql, start);
        let units = sql[start..end].encode_utf16().count();
        out.push(TextError {
            error_class: e.error.error_class().name(),
            sql_state: e.error.sql_state(),
            message: e.error.message().to_owned(),
            bytes: start..end,
            utf16: place.utf16..place.utf16 + units,
            line: place.newlines + 1,
            column: place.column,
        });
    }
    out
}

/// A position that only moves forward, so that many errors cost one pass over the text.
#[derive(Default)]
struct Place {
    byte: usize,
    utf16: usize,
    newlines: usize,
    column: usize,
}

impl Place {
    fn advance(&mut self, sql: &str, to: usize) {
        for c in sql[self.byte..to].chars() {
            self.utf16 += c.len_utf16();
            if c == '\n' {
                self.newlines += 1;
                self.column = 0;
            } else {
                self.column += 1;
            }
        }
        self.byte = to;
    }
}

/// The bytes of each statement of `sql`, without the `;` that ends it and without the spaces and
/// comments around it. A `;` in a string, a quoted name or a comment ends nothing, and a script
/// (`BEGIN ... END`) is one statement; a script without its `END` runs to the end of the text.
///
/// ```
/// use krishiv_sql::statement_ranges;
///
/// let sql = "SELECT ';'; BEGIN SELECT 1; SELECT 2; END; -- done";
/// let texts: Vec<&str> = statement_ranges(sql).into_iter().map(|r| &sql[r]).collect();
/// assert_eq!(texts, ["SELECT ';'", "BEGIN SELECT 1; SELECT 2; END"]);
/// ```
#[must_use]
pub fn statement_ranges(sql: &str) -> Vec<Range<usize>> {
    let toks = significant_tokens(sql);
    statements(sql, &toks)
        .into_iter()
        .map(|r| toks[r.start].span.start..toks[r.end - 1].span.end)
        .collect()
}

/// The nesting of the deepest statement of `sql`, counted from its tokens before anything is
/// parsed: brackets, `CASE`, the `<` of complex types, lambda bodies, and long chains of set
/// operations (eight count as a level). It may be too high, so a caller with a small stack can
/// refuse a text by it. Chains of other operators (`NOT NOT a`) are not counted: they take little
/// stack, and the parser limits them itself.
///
/// ```
/// assert_eq!(krishiv_sql::deepest_nesting("SELECT (1); SELECT ((1)), (2)"), 2);
/// ```
#[must_use]
pub fn deepest_nesting(sql: &str) -> usize {
    let toks = significant_tokens(sql);
    statements(sql, &toks)
        .into_iter()
        .map(|r| nesting_bound(sql, &toks[r]))
        .max()
        .unwrap_or(0)
}

fn significant_tokens(sql: &str) -> Vec<Token> {
    let mut toks = tokenize(sql);
    toks.retain(|t| !t.kind.is_trivia());
    toks
}

/// The tokens of each statement; no range is empty.
fn statements(sql: &str, toks: &[Token]) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < toks.len() {
        let end = statement_end(sql, toks, at);
        if end > at {
            out.push(at..end);
        }
        at = end + 1;
    }
    out
}

/// The index of the `;` that ends the statement starting at token `at`, or the number of tokens.
fn statement_end(sql: &str, toks: &[Token], at: usize) -> usize {
    let mut script = Script::new(sql, toks, at);
    let mut i = at;
    while i < toks.len() {
        if toks[i].kind == TokenKind::Sym(Sym::Semi) && script.open.is_empty() {
            return i;
        }
        // Outside a script only a `;` matters.
        i = if script.is_script {
            script.step(i)
        } else {
            i + 1
        };
    }
    i
}

/// What an `END` closes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Open {
    /// `BEGIN ... END`.
    Compound,
    /// `CASE ... END` in an expression.
    CaseExpression(bool),
    /// A statement closed by `END` and this word (`IF`, `CASE`, `LOOP` ...).
    Block(&'static str),
}

/// Follows the nesting of a script's blocks, token by token. It reads no more grammar than that,
/// so a script with a syntax error still ends at its own `END`, unless the `;` before it is missing.
struct Script<'a> {
    sql: &'a str,
    toks: &'a [Token],
    is_script: bool,
    open: Vec<Open>,
    /// Whether the next token starts a statement.
    fresh: bool,
    /// Whether the current statement is a `DECLARE ... HANDLER`, whose body may be a `BEGIN`.
    handler: bool,
}

impl<'a> Script<'a> {
    fn new(sql: &'a str, toks: &'a [Token], at: usize) -> Self {
        let mut script = Self {
            sql,
            toks,
            is_script: false,
            open: Vec::new(),
            fresh: true,
            handler: false,
        };
        // `BEGIN;` starts a transaction elsewhere; it opens no block here.
        script.is_script = script.word(at, "BEGIN")
            && toks
                .get(at + 1)
                .is_some_and(|t| t.kind != TokenKind::Sym(Sym::Semi));
        script
    }

    fn word(&self, i: usize, kw: &str) -> bool {
        self.toks
            .get(i)
            .is_some_and(|t| t.kind == TokenKind::Word && is_kw(t.span.text(self.sql), kw))
    }

    fn sym(&self, i: usize, sym: Sym) -> bool {
        self.toks
            .get(i)
            .is_some_and(|t| t.kind == TokenKind::Sym(sym))
    }

    /// Whether an operand ends before the token at `i`.
    fn operand_before(&self, i: usize) -> bool {
        let qualified = i > 1 && self.sym(i - 2, Sym::Dot);
        // `CASE END` is no expression, so a `case` right before `END` is a column name.
        qualified
            || (i > 0 && self.word(i - 1, "CASE"))
            || i.checked_sub(1)
                .and_then(|p| self.toks.get(p))
                .is_some_and(|t| ends_operand(self.sql, t))
    }

    /// Reads the token at `i` and returns the index of the next one to read.
    fn step(&mut self, i: usize) -> usize {
        let fresh = std::mem::replace(&mut self.fresh, false);
        if self.sym(i, Sym::Semi) {
            self.fresh = true;
            self.handler = false;
            // An expression ends here at the latest: `SELECT case FROM t;` opened none.
            while self
                .open
                .pop_if(|o| matches!(o, Open::CaseExpression(_)))
                .is_some()
            {}
            return i + 1;
        }
        // `t.end`, `t.case` and `AS end` are names; `AS CASE` may start an expression.
        if i > 0 && (self.sym(i - 1, Sym::Dot) || (self.word(i - 1, "AS") && !self.word(i, "CASE")))
        {
            return i + 1;
        }
        if fresh {
            // `label: BEGIN`, also when the label is a keyword.
            if self.sym(i + 1, Sym::Colon) {
                self.fresh = true;
                return i + 2;
            }
            // `DECLARE EXIT HANDLER`; elsewhere `handler` is a name.
            self.handler = self.word(i, "DECLARE") && self.word(i + 2, "HANDLER");
            for block in ["IF", "CASE", "WHILE", "REPEAT", "LOOP", "FOR"] {
                if self.word(i, block) {
                    self.open.push(Open::Block(block));
                    self.fresh = matches!(block, "REPEAT" | "LOOP");
                    return i + 1;
                }
            }
        }
        if (fresh || self.handler) && self.word(i, "BEGIN") {
            self.open.push(Open::Compound);
            self.fresh = true;
            self.handler = false;
            // `BEGIN NOT ATOMIC`.
            let atomic = self.word(i + 1, "NOT") && self.word(i + 2, "ATOMIC");
            return if atomic { i + 3 } else { i + 1 };
        }
        // `CASE` can be a column name. It is one if no `WHEN` of its own came before a word that
        // closes or continues the block around it.
        if ["THEN", "ELSE", "DO", "END"]
            .iter()
            .any(|w| self.word(i, w))
        {
            while self
                .open
                .pop_if(|o| *o == Open::CaseExpression(false))
                .is_some()
            {}
        }
        if self.word(i, "WHEN") {
            if let Some(Open::CaseExpression(seen)) = self.open.last_mut() {
                *seen = true;
            }
        } else if self.word(i, "CASE") {
            self.open.push(Open::CaseExpression(false));
        } else if self.word(i, "END") {
            // The statements of a block end with `;`, so its `END` starts a statement; any other
            // `end` is a name (`AS t(end)`), except in `END IF` and the like, and in a `CASE`.
            match self.open.last() {
                Some(Open::Block(block)) if self.word(i + 1, block) => {
                    self.open.pop();
                    return i + 2;
                }
                // After `WHEN` or `ELSE` it is a name.
                Some(Open::CaseExpression(_)) => {
                    if self.operand_before(i) {
                        self.open.pop();
                    }
                }
                Some(_) if fresh => {
                    self.open.pop();
                }
                _ => {}
            }
        } else if self.word(i, "THEN") || self.word(i, "ELSE") {
            self.fresh = matches!(self.open.last(), Some(Open::Block("IF" | "CASE")));
        } else if self.word(i, "DO") {
            self.fresh = matches!(self.open.last(), Some(Open::Block("WHILE" | "FOR")));
        }
        i + 1
    }
}
