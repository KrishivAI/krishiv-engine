// SPDX-License-Identifier: Apache-2.0
//! Keywords read as columns and the `CASE` expression (`impl Parser`, split
//! from `expr.rs`): whether `NOT`, `CASE` or another keyword at the cursor is
//! the keyword or a column, as ANTLR's prediction takes it, and the `CASE`
//! expression with its per-position memo.

use super::expr::{BRANCH_END, boxed};
use super::{CaseMemo, CasePart, Checkpoint, Fail, PR, Parser};
use crate::MAX_DEPTH;
use crate::ast::{Expr, ExprKind, WhenClause};
use crate::keywords::CLAUSE_WORD;
use crate::lexer::{Sym, TokenKind};
use krishiv_common::error::ErrorClass;

impl Parser<'_> {
    /// Whether the `NOT` here is a column, as Spark reads `SELECT NOT`,
    /// `NOT = 1`, `NOT.x`, `NOT::INT` and `NOT[0]`: no operand can follow
    /// it (a postfix operator does instead). `+` and `-` do
    /// (`NOT + 1` is `NOT (+1)`). Nor can `IS`, `AND`, `OR` or the end of a
    /// `CASE` branch (`NOT IS NULL`, `WHEN y < not THEN`),
    /// and before `->` it is a lambda parameter.
    pub(super) fn not_is_column(&self) -> bool {
        if self.sym_at(1, Sym::Star) && self.not_star_is_operator() {
            return false;
        }
        let operand_sign = self.sym_at(1, Sym::Plus) || self.sym_at(1, Sym::Minus);
        !operand_sign
            && (self.reserved_as_column()
                || self.sym_at(1, Sym::Dot)
                || self.sym_at(1, Sym::DoubleColon)
                || self.sym_at(1, Sym::LBracket)
                || self.sym_at(1, Sym::Arrow)
                || (!self.opts.enforce_reserved_keywords
                    && self.any_kw_at(1, BRANCH_END)
                    && !self.not_takes_operand(1)))
    }

    /// Whether `NOT *` here is the operator over a star, as ANTLR predicts
    /// it (Spark 4.2.0 runs, #1196): the token after `*` ends or continues
    /// the expression (`WHERE NOT *`, `NOT * = 1` is `NOT (* = 1)`,
    /// `NOT * - a`, `NOT * IN (1)`, `NOT *.a`, `NOT * EXCEPT (a)`), or a
    /// bare alias or alias list ends the select item there (`SELECT NOT * x
    /// FROM t`, `SELECT NOT * (a)`). Before an operand the `*` multiplies the
    /// column `not` (`NOT * 2`, `NOT * 'x'`, `NOT * ~a`, `WHERE NOT * a`,
    /// `SELECT NOT * a + 1`).
    fn not_star_is_operator(&self) -> bool {
        let in_item = self
            .item_start
            .is_some_and(|start| self.depth_since(start) == 0);
        if self.single_string_at(2)
            || matches!(self.kind(2), Some(TokenKind::Number(_)))
            || self.sym_at(2, Sym::Tilde)
        {
            return false;
        }
        if self.sym_at(2, Sym::LParen) {
            return in_item;
        }
        (in_item && self.item_ends_after(2))
            || self.expr_may_end_at(2)
            || self.expr_continues_at(2)
            || self.kw_at(2, "EXCEPT")
    }

    /// Whether the `NOT` before the word at offset `w` (one of
    /// [`BRANCH_END`]) is the operator with that word as a column operand,
    /// as ANTLR takes it when the operator reading can go on after the
    /// word; otherwise `NOT` is the column and the word continues it.
    /// - A word that closes the current `CASE` part does so unless the
    ///   operator reading goes on: a second closer or a continuation after
    ///   it (`ELSE not END` is the column, `THEN not END END` and `THEN NOT
    ///   end IS NULL END` the operator).
    /// - At a select item's top level the item may end after the word or
    ///   after a bare alias (`SELECT NOT END`, `SELECT NOT AND x`).
    /// - Elsewhere the operator when an expression may end or go on after
    ///   the word (`WHERE NOT END`, `x -> NOT AND`, `WHEN NOT END THEN`,
    ///   `NOT IS IN (1)`, `NOT END[0]`), the column when only the word's own
    ///   reading continues (`WHERE NOT IS NULL`, `WHERE NOT AND x`).
    pub(super) fn not_takes_operand(&self, w: usize) -> bool {
        let part = self
            .case_part
            .filter(|(start, _)| self.depth_since(*start) == 0);
        if let Some((_, part)) = part {
            if self.any_kw_at(w, part.closers()) {
                return self.any_kw_at(w + 1, part.closers())
                    || self.expr_continues_at(w + 1)
                    || (self.binary_op_at(w + 1) && self.part_closer_after(w + 1, part));
            }
        } else if self
            .item_start
            .is_some_and(|start| self.depth_since(start) == 0)
            && self.item_ends_after(w + 1)
        {
            return true;
        }
        self.expr_may_end_at(w + 1) || self.expr_continues_at(w + 1)
    }

    /// Whether the token at offset `n` is a binary operator, `AND` or `OR`.
    pub(super) fn binary_op_at(&self, n: usize) -> bool {
        use Sym::{
            Amp, Caret, Concat, Eq, Ge, Gt, Le, Lt, Minus, Neq, NullSafeEq, Percent, Pipe, Plus,
            Slash, Star,
        };
        self.any_kw_at(n, &["AND", "OR"])
            || matches!(self.kind(n), Some(TokenKind::Sym(s)) if [
                Amp, Caret, Concat, Eq, Ge, Gt, Le, Lt, Minus, Neq, NullSafeEq, Percent, Pipe,
                Plus, Slash, Star,
            ]
            .contains(&s))
    }

    /// Whether a word closing `part` follows offset `n` in the same brackets
    /// and outside any `CASE` that starts after `n`: the operator reading of
    /// `NOT` can then end the part (`THEN NOT end = 1 END`, Spark
    /// `NOT ('end = 1)`), where `ELSE not END AND x FROM t` has no closer
    /// left, so `NOT` is the column there. Read from the statement's
    /// [`Self::closer_ahead_table`], so each lookup is constant time.
    pub(super) fn part_closer_after(&self, n: usize, part: CasePart) -> bool {
        let want = part
            .closers()
            .iter()
            .fold(0u8, |bits, word| bits | closer_bit(word));
        self.closer_ahead
            .get(self.pos + n)
            .is_some_and(|ahead| ahead & want != 0)
    }

    /// Whether the first word closing a `CASE` part (`WHEN`, `THEN`, `ELSE`,
    /// `END`) after offset `n`, in the same brackets and outside any `CASE`
    /// that starts after `n`, closes `part`: a nested `CASE` read there leaves
    /// the enclosing `CASE` a way to go on. `THEN` first (a `MERGE ... WHEN
    /// MATCHED AND CASE WHEN x THEN case + 1 WHEN y THEN 2 END > 0 THEN
    /// DELETE`) or nothing leaves it none, and ANTLR reads the column (Spark
    /// 4.2.0 `('case + 1)`).
    pub(super) fn part_closes_next_after(&self, n: usize, part: CasePart) -> bool {
        self.closes_part_at(self.pos + n, part)
    }

    /// [`Self::part_closes_next_after`] for the token at position `at`.
    fn closes_part_at(&self, at: usize, part: CasePart) -> bool {
        let want = part
            .closers()
            .iter()
            .fold(0u8, |bits, word| bits | closer_bit(word));
        self.closer_ahead
            .get(at)
            .is_some_and(|ahead| (ahead >> 4) & want != 0)
    }

    /// For each token `i` (and one past the last), the `CASE` words
    /// (`WHEN`, `THEN`, `ELSE`, `END` as [`closer_bit`]s) a scan from `i`
    /// meets in `i`'s brackets, outside any `CASE` that starts at or after
    /// `i`, before those brackets close or a `;` or `,` at their level (a
    /// `CASE` never spans a comma of its own brackets): one pass
    /// left to right pairs brackets and each `CASE` with its `END`, one pass
    /// right to left fills the table (low four bits: every such word; high
    /// four: the first one). Built at the start of the statement
    /// (the cursor at token 0, so offsets are positions).
    pub(super) fn closer_ahead_table(&self, case_words: &[u8]) -> Vec<u8> {
        const NONE: usize = usize::MAX;
        let len = self.toks.len();
        // The closing bracket of each opening one, and the `END` of each
        // `CASE`, in its brackets (`NONE` when unclosed).
        let (mut bracket_end, mut case_end) = (vec![NONE; len], vec![NONE; len]);
        // The open brackets, each with the `CASE`s open at its level; the
        // first level is the statement's.
        let mut levels: Vec<(usize, Vec<usize>)> = vec![(NONE, vec![])];
        let word = |i: usize| case_words.get(i).copied().unwrap_or(0);
        for i in 0..len {
            match self.kind(i) {
                Some(TokenKind::Sym(Sym::LParen | Sym::LBracket)) => levels.push((i, vec![])),
                Some(TokenKind::Sym(Sym::RParen | Sym::RBracket)) => {
                    if levels.len() > 1
                        && let Some((open, _)) = levels.pop()
                        && let Some(end) = bracket_end.get_mut(open)
                    {
                        *end = i;
                    } else if let Some((_, cases)) = levels.last_mut() {
                        cases.clear();
                    }
                }
                Some(TokenKind::Sym(Sym::Semi | Sym::Comma)) => {
                    if let Some((_, cases)) = levels.last_mut() {
                        cases.clear();
                    }
                }
                Some(TokenKind::Word) if word(i) & CASE_BIT != 0 && self.case_starts_at(i) => {
                    if let Some((_, cases)) = levels.last_mut() {
                        cases.push(i);
                    }
                }
                Some(TokenKind::Word) if word(i) & 8 != 0 => {
                    if let Some((_, cases)) = levels.last_mut()
                        && let Some(open) = cases.pop()
                        && let Some(end) = case_end.get_mut(open)
                    {
                        *end = i;
                    }
                }
                _ => {}
            }
        }
        let mut out = vec![0u8; len + 1];
        for i in (0..len).rev() {
            let after = |end: usize| {
                if end == NONE {
                    0
                } else {
                    out.get(end + 1).copied().unwrap_or(0)
                }
            };
            let ahead = match self.kind(i) {
                Some(TokenKind::Sym(Sym::LParen | Sym::LBracket)) => {
                    after(bracket_end.get(i).copied().unwrap_or(NONE))
                }
                Some(TokenKind::Sym(Sym::RParen | Sym::RBracket | Sym::Semi | Sym::Comma)) => 0,
                Some(TokenKind::Word) if case_end.get(i).is_some_and(|&e| e != NONE) => {
                    after(case_end.get(i).copied().unwrap_or(NONE))
                }
                Some(TokenKind::Word) if word(i) & CASE_BIT != 0 && self.case_starts_at(i) => 0,
                Some(TokenKind::Word) => {
                    // Low four bits: every closer ahead; high four: the first.
                    let next = out.get(i + 1).copied().unwrap_or(0);
                    let own = word(i) & !CASE_BIT;
                    let first = if own == 0 { next >> 4 } else { own };
                    own | (next & 0x0f) | (first << 4)
                }
                _ => out.get(i + 1).copied().unwrap_or(0),
            };
            if let Some(slot) = out.get_mut(i) {
                *slot = ahead;
            }
        }
        out
    }

    /// Whether `CASE` at offset `n` may start a `CASE` expression, for
    /// [`Self::closer_ahead_table`]: not a qualified name's part (`t.case`,
    /// `case.x`), nor a column the column rule takes (`= case END`,
    /// `case + 1`, `case * case`, `case || 'x'`, see
    /// [`Self::column_follows`]), nor one without a `WHEN` after it in its
    /// brackets (`case - 1 END`), which no `CASE` expression can be.
    fn case_starts_at(&self, n: usize) -> bool {
        self.kw_at(n, "CASE")
            && !(n > 0 && self.sym_at(n - 1, Sym::Dot))
            && !self.sym_at(n + 1, Sym::Dot)
            && !self.column_follows(n + 1)
            && !self.any_kw_at(n + 1, &["END", "THEN", "ELSE", "WHEN"])
            && self.when_ahead.get(self.pos + n).copied().unwrap_or(false)
    }

    /// Whether the token at offset `n` continues an expression before it: a
    /// field or element access, call arguments, a string (a typed literal),
    /// `::`, `COLLATE` (not under the Spark 3.5 grammar), `DIV` or a predicate (`IS NULL`, `IN`, `BETWEEN`,
    /// `LIKE`, ..., also after `NOT`).
    pub(super) fn expr_continues_at(&self, n: usize) -> bool {
        const PREDICATES: &[&str] = &["IN", "BETWEEN", "LIKE", "ILIKE", "RLIKE", "REGEXP"];
        const IS_TAIL: &[&str] = &["NULL", "NOT", "TRUE", "FALSE", "UNKNOWN", "DISTINCT"];
        self.sym_at(n, Sym::Dot)
            || self.sym_at(n, Sym::LBracket)
            // The word is then a call or a typed literal (`NOT and(x)`).
            || self.sym_at(n, Sym::LParen)
            || self.single_string_at(n)
            || self.sym_at(n, Sym::DoubleColon)
            || self.any_kw_at(n, PREDICATES)
            || self.kw_at(n, "DIV")
            || self.collate_clause_at(n)
            || (self.kw_at(n, "IS") && self.any_kw_at(n + 1, IS_TAIL))
            || (self.kw_at(n, "NOT") && self.any_kw_at(n + 1, PREDICATES))
    }

    /// The bracket depth of the cursor relative to the token `start`, from
    /// the statement's running depth (constant time).
    pub(super) fn depth_since(&self, start: usize) -> i64 {
        if start > self.pos {
            return 0;
        }
        let at = |i: usize| self.depth_before.get(i).copied().unwrap_or(0);
        at(self.pos) - at(start)
    }

    /// Whether the token at offset `n` may follow a complete expression:
    /// the end of a list or statement, a clause, a `CASE` keyword, `AND`,
    /// `OR`, `AS` or a binary operator.
    pub(super) fn expr_may_end_at(&self, n: usize) -> bool {
        use Sym::{
            Amp, Caret, Concat, Eq, Ge, Gt, Le, Lt, Minus, Neq, NullSafeEq, Percent, Pipe, Plus,
            RBracket, Slash, Star,
        };
        const WORDS: &[&str] = &["FROM", "THEN", "ELSE", "END", "WHEN", "AND", "OR", "AS"];
        self.item_end_at(n)
            || self.any_kw_at(n, WORDS)
            || (self.kind(n) == Some(TokenKind::Word) && self.class(n) & CLAUSE_WORD != 0)
            || matches!(self.kind(n), Some(TokenKind::Sym(s)) if [
                Amp, Caret, Concat, Eq, Ge, Gt, Le, Lt, Minus, Neq, NullSafeEq, Percent, Pipe,
                Plus, RBracket, Slash, Star,
            ]
            .contains(&s))
    }

    /// Whether the select item can end at offset `n`, or after a bare alias
    /// there.
    pub(super) fn item_ends_after(&self, n: usize) -> bool {
        let ends = |n: usize| {
            self.item_end_at(n)
                || self.kw_at(n, "FROM")
                || (self.kind(n) == Some(TokenKind::Word) && self.class(n) & CLAUSE_WORD != 0)
        };
        let alias = matches!(self.kind(n), Some(TokenKind::Word | TokenKind::QuotedIdent));
        ends(n) || (alias && ends(n + 1))
    }

    /// Whether `CASE` here is a column, as Spark reads `SELECT CASE`,
    /// `SELECT CASE END` (a column `CASE` aliased `END`) and `SELECT case x
    /// FROM t` or `SELECT case AS x FROM t` (Spark 3.5.10 and 4.3.0: one
    /// column `x`) unless keywords are enforced: no `WHEN` or operand can
    /// follow it, only an alias and the item's end.
    pub(super) fn case_is_column(&self) -> bool {
        let ends = |n: usize| {
            self.item_end_at(n)
                || self.kw_at(n, "FROM")
                || (self.kind(n) == Some(TokenKind::Word) && self.class(n) & CLAUSE_WORD != 0)
        };
        let alias_at = |n: usize| {
            matches!(self.kind(n), Some(TokenKind::Word | TokenKind::QuotedIdent))
                && !self.any_kw_at(n, &["WHEN", "AS"])
        };
        let alias_then_end =
            (alias_at(1) && ends(2)) || (self.kw_at(1, "AS") && alias_at(2) && ends(3));
        !self.opts.enforce_reserved_keywords && (self.reserved_as_column() || alias_then_end)
    }

    /// Whether `CASE` here may be either a `CASE` expression or a column:
    /// the next token continues both (`CASE - x WHEN ...` against
    /// `case - y`, `CASE from - 1 WHEN ...` against `case FROM t`), so
    /// `case_or_column` tries the expression first.
    pub(super) fn case_may_be_column(&self) -> bool {
        !self.kw_at(1, "WHEN") && self.reserved_column_here()
    }

    /// Whether `CASE WHEN` here, inside a part of an enclosing `CASE` in the
    /// same brackets, may still be a column: when the searched `CASE` would
    /// take every word that can close the enclosing part, ANTLR reads the
    /// column and the `WHEN` continues the enclosing `CASE` (Spark 4.2.0:
    /// `CASE WHEN a THEN CASE WHEN b THEN 1 END FROM t` is `THEN 'CASE WHEN
    /// 'b THEN 1 END`), so `case_or_column` decides.
    pub(super) fn searched_case_may_be_column(&self) -> bool {
        !self.opts.enforce_reserved_keywords
            && self.kw_at(1, "WHEN")
            && self
                .case_part
                .is_some_and(|(start, _)| self.depth_since(start) == 0)
    }

    /// Whether a `WHEN` follows in the brackets of the `CASE` here: without
    /// one no `CASE` expression can start here, so `case_or_column` takes the
    /// column without a speculative read (a flat chain `case + 1 > 0 OR ...`
    /// would otherwise read every later term inside the first's operand).
    fn when_ahead(&self) -> bool {
        self.when_ahead.get(self.pos).copied().unwrap_or(false)
    }

    /// A searched `CASE WHEN` in an enclosing `CASE` part (see
    /// [`Self::searched_case_may_be_column`]): the `CASE` expression, unless
    /// it parses and leaves no word that could close the enclosing part, when
    /// `None` makes `CASE` the column. Its errors, the depth cap included,
    /// stay the expression's.
    pub(super) fn searched_case_or_column(&mut self) -> PR<Option<ExprKind>> {
        let part = self
            .case_part
            .filter(|(start, _)| self.depth_since(*start) == 0)
            .map(|(_, part)| part);
        let at = self.checkpoint();
        let kind = match self.case_expr() {
            Ok(kind) => kind,
            Err(e) => {
                self.commit(at);
                return Err(e);
            }
        };
        if part.is_some_and(|part| !self.part_closes_next_after(0, part)) {
            self.restore(at);
            return Ok(None);
        }
        self.commit(at);
        Ok(Some(kind))
    }

    /// `CASE` that may be a column: the `CASE` expression if it parses, as
    /// ANTLR's prediction takes it, else `None` and `CASE` is a column
    /// (`(case, y) -> case - y`, `CASE WHEN case IS NULL THEN ...`, `ON
    /// t.id = case - 1 WHEN MATCHED`).
    pub(super) fn case_or_column(&mut self) -> PR<Option<ExprKind>> {
        if self.case_column_at == Some(self.pos) || !self.when_ahead() {
            return Ok(None);
        }
        // The enclosing `CASE` part, when this `CASE` is in its brackets.
        let part = self
            .case_part
            .filter(|(start, _)| self.depth_since(*start) == 0)
            .map(|(_, part)| part);
        // A reading already parsed here that leaves no word to close the
        // enclosing part is the column (as below) without copying its tree:
        // each `case` of a chain `case + 1 > 0 OR ... OR CASE WHEN ...`
        // meets every later one, and copying each was cubic in the chain.
        if let (Some(part), Some(&CaseMemo::Parsed(_, end, height))) =
            (part, self.case_memo.get(&self.pos))
            && self.depth + height <= MAX_DEPTH
            && !self.closes_part_at(end, part)
        {
            return Ok(None);
        }
        let at = self.checkpoint();
        match self.case_expr() {
            // The nested reading took every word that could close the
            // enclosing part (`THEN case + 1 WHEN false THEN 2 END FROM t`):
            // the enclosing `CASE` cannot end, so ANTLR's full-context
            // prediction takes the column (Spark `('case + 1)`).
            Ok(_) if part.is_some_and(|part| !self.part_closes_next_after(0, part)) => {
                self.restore(at);
                Ok(None)
            }
            Ok(kind) => {
                self.commit(at);
                Ok(Some(kind))
            }
            // The speculative reading ran into the depth cap (each `case`
            // of a flat chain read as a `CASE` nests the rest of the chain
            // in its operand): the column reading decides, and reports the
            // cap itself if it is too deep too. Remembered as a failed
            // reading, so later visits do not try again.
            Err(Fail::Fatal(e)) if e.error.error_class() == ErrorClass::FailedToParseTooComplex => {
                self.restore(at);
                let memo = CaseMemo::Failed {
                    far: self.far,
                    matched: self.matched,
                    missing: self.missing,
                };
                self.case_memo.insert(self.pos, memo);
                Ok(None)
            }
            Err(Fail::Fatal(e)) => Err(Fail::Fatal(e)),
            Err(Fail::Syntax) => {
                self.restore_keeping_far(at);
                Ok(None)
            }
        }
    }

    /// Rewinds to `at` after a failed speculative read, keeping its furthest
    /// failure when that is further than any before: Spark reports the
    /// furthest token any reading reached.
    pub(super) fn restore_keeping_far(&mut self, at: Checkpoint) {
        let (far, matched, missing) = (self.far, self.matched, self.missing);
        self.restore(at);
        if far > self.far {
            self.far = far;
            self.matched = matched;
            self.missing = missing;
        }
    }

    /// Whether the reserved word here is a column, because no keyword
    /// reading can continue with the next token (`all, b`, `all * 2`,
    /// `all FROM t`).
    /// Spark accepts every keyword as an identifier unless keywords are
    /// enforced.
    pub(super) fn reserved_as_column(&self) -> bool {
        if self.opts.enforce_reserved_keywords || self.kind(0) != Some(TokenKind::Word) {
            return false;
        }
        // A select list is never empty: a `FROM` that starts one is its first
        // column (`SELECT FROM t` is the column `FROM` aliased `t`).
        if self.kw_at(0, "FROM") && self.in_named > 0 && self.item_start == Some(self.pos) {
            return true;
        }
        self.column_follows(1)
    }

    /// Whether the token at offset `n` ends a reserved word before it as a
    /// column (see [`Self::reserved_as_column`]): nothing, `FROM`, a binary
    /// operator but `-`, `,`, `)` or `;`.
    fn column_follows(&self, n: usize) -> bool {
        use Sym::{
            Amp, Caret, Comma, Concat, Eq, Ge, Gt, Le, Lt, Neq, Percent, Pipe, Plus, RParen, Semi,
            Slash, Star,
        };
        match self.kind(n) {
            None => true,
            Some(TokenKind::Word) => self.kw_at(n, "FROM"),
            Some(TokenKind::Sym(s)) => [
                Amp, Caret, Comma, Concat, Eq, Ge, Gt, Le, Lt, Neq, Percent, Pipe, Plus, RParen,
                Semi, Slash, Star,
            ]
            .contains(&s),
            Some(_) => false,
        }
    }

    /// Whether the reserved word starting a primary is a column, as Spark
    /// reads every keyword unless keywords are enforced: no keyword reading
    /// of it continues with the next token, which here may also be `-`, a
    /// field or element access, `]`, an infix keyword, `AS` or a `CASE` branch
    /// keyword (`left - right`, `all.a`, `on[0]`, `a[from]`, `from IS NULL`,
    /// `cast(time AS string)`, `time AS t`,
    /// `WHEN x < right THEN`: the bodies of lambdas whose parameters are
    /// keywords).
    pub(super) fn reserved_column_here(&self) -> bool {
        const FOLLOW: &[&str] = &[
            "AND", "OR", "IS", "IN", "NOT", "BETWEEN", "LIKE", "ILIKE", "RLIKE", "REGEXP", "DIV",
            "WHEN", "THEN", "ELSE", "END", "AS",
        ];
        if self.reserved_as_column() {
            return true;
        }
        if self.opts.enforce_reserved_keywords || self.kind(0) != Some(TokenKind::Word) {
            return false;
        }
        // The operand of a `NOT` that takes it (`SELECT NOT AND x` is `NOT
        // and AS x`, `WHERE NOT END`; see `not_takes_operand`).
        if self.kw_before("NOT") && self.any_kw_at(0, BRANCH_END) && self.not_takes_operand(0) {
            return true;
        }
        self.sym_at(1, Sym::Minus)
            || self.sym_at(1, Sym::Dot)
            || self.sym_at(1, Sym::LBracket)
            || self.sym_at(1, Sym::DoubleColon)
            || self.sym_at(1, Sym::RBracket)
            || self.sym_at(1, Sym::NullSafeEq)
            || self.any_kw_at(1, FOLLOW)
    }

    #[inline(never)]
    pub(super) fn case_expr(&mut self) -> PR<ExprKind> {
        let key = self.pos;
        match self.case_memo.get(&key) {
            Some(CaseMemo::Parsed(kind, end, height)) => {
                let (kind, end, height) = (kind.clone(), *end, *height);
                super::work::add(end.saturating_sub(key));
                self.grow(height)?;
                self.pos = end;
                return Ok(kind);
            }
            Some(&CaseMemo::Failed {
                far,
                matched,
                missing,
            }) => {
                if far > self.far {
                    self.far = far;
                    self.matched = matched;
                    self.missing = missing;
                }
                return Err(Fail::Syntax);
            }
            Some(CaseMemo::Seen) | None => {}
        }
        let deferred = self.deferred.is_some();
        let outer = self.case_part.take();
        let done = self.measured(Self::case_expr_uncached);
        self.case_part = outer;
        match &done {
            Ok((kind, height)) if self.deferred.is_some() == deferred => {
                let memo = if self.case_memo.contains_key(&key) {
                    CaseMemo::Parsed(kind.clone(), self.pos, *height)
                } else {
                    CaseMemo::Seen
                };
                self.case_memo.insert(key, memo);
            }
            Err(Fail::Syntax) => {
                let memo = CaseMemo::Failed {
                    far: self.far,
                    matched: self.matched,
                    missing: self.missing,
                };
                self.case_memo.insert(key, memo);
            }
            _ => {}
        }
        done.map(|(kind, _)| kind)
    }

    /// Runs `f` with `part` as the current `CASE` part.
    pub(super) fn in_case_part<T>(&mut self, part: CasePart, f: impl FnOnce(&mut Self) -> T) -> T {
        let outer = self.case_part.replace((self.pos, part));
        let out = f(self);
        self.case_part = outer;
        out
    }

    pub(super) fn case_expr_uncached(&mut self) -> PR<ExprKind> {
        self.bump();
        // `CASE when - 1 WHEN 0 THEN ...`: a `WHEN` that may be a column
        // starts the operand when the searched form does not parse (the
        // searched form's error stands when neither does).
        if self.kw_at(0, "WHEN") && self.reserved_column_here() {
            let at = self.checkpoint();
            match self.case_branches(None) {
                Err(Fail::Syntax) => {}
                done => {
                    self.commit(at);
                    return done;
                }
            }
            let failed = self.checkpoint();
            self.restore(at);
            let at = self.checkpoint();
            let operand = match self.in_case_part(CasePart::Operand, Self::expr) {
                Ok(e) => Some(boxed(e)),
                Err(Fail::Fatal(e)) => return Err(Fail::Fatal(e)),
                Err(Fail::Syntax) => None,
            };
            if operand.is_some()
                && let Ok(kind) = self.case_branches(operand)
            {
                self.commit(at);
                return Ok(kind);
            }
            self.restore(failed);
            return self.fail();
        }
        if self.kw_at(0, "WHEN") {
            return self.case_branches(None);
        }
        // A `CASE` that starts the operand is read as one; when that leaves
        // no `WHEN` (`CASE case - 1 WHEN 0 THEN 1 END` in a lambda over
        // `case`), it is the column instead.
        let operand_start = self.pos;
        let at = self.checkpoint();
        let operand = self.in_case_part(CasePart::Operand, Self::expr)?;
        let case_first = self.toks.get(operand_start).is_some_and(|t| {
            t.kind == TokenKind::Word && crate::keywords::is_kw(t.span.text(self.src), "CASE")
        });
        if !self.kw_at(0, "WHEN") && case_first {
            let first = self.checkpoint();
            self.restore(at);
            let outer = self.case_column_at.replace(operand_start);
            let again = self.in_case_part(CasePart::Operand, Self::expr);
            self.case_column_at = outer;
            if let Ok(operand) = again
                && self.kw_at(0, "WHEN")
            {
                return self.case_branches(Some(boxed(operand)));
            }
            self.restore(first);
            return self.case_branches(Some(boxed(operand)));
        }
        self.commit(at);
        self.case_branches(Some(boxed(operand)))
    }

    /// The `WHEN ... THEN ...` branches, `ELSE` and `END` of a `CASE`.
    pub(super) fn case_branches(&mut self, operand: Option<Box<Expr>>) -> PR<ExprKind> {
        let mut branches = vec![];
        while self.kw_at(0, "WHEN") {
            let start = self.start();
            self.bump();
            let condition = self.in_case_part(CasePart::Condition, Self::expr)?;
            self.expect_kw("THEN")?;
            let result = self.in_case_part(CasePart::Result, Self::expr)?;
            branches.push(WhenClause {
                condition,
                result,
                span: self.span_from(start),
            });
        }
        if branches.is_empty() {
            return self.fail();
        }
        let else_result = if self.eat_kw("ELSE") {
            Some(boxed(self.in_case_part(CasePart::Else, Self::expr)?))
        } else {
            None
        };
        self.expect_kw("END")?;
        Ok(ExprKind::Case {
            operand,
            branches,
            else_result,
        })
    }
}

/// The bit of a `CASE` word in [`Parser::closer_ahead_table`] (0 for any
/// other word).
/// The [`case_word`] bit of `CASE` (the closers take the low four bits).
pub(super) const CASE_BIT: u8 = 16;

/// A word's `CASE` keyword bits, computed once per token: the [`closer_bit`]
/// of `WHEN`, `THEN`, `ELSE` or `END`, or [`CASE_BIT`]. An ASCII word of
/// another length is none of them without a comparison.
pub(super) fn case_word(word: &str) -> u8 {
    use crate::keywords::is_kw;
    if word.is_ascii() && !(3..=4).contains(&word.len()) {
        0
    } else if is_kw(word, "CASE") {
        CASE_BIT
    } else {
        closer_bit(word)
    }
}

fn closer_bit(word: &str) -> u8 {
    use crate::keywords::is_kw;
    if is_kw(word, "WHEN") {
        1
    } else if is_kw(word, "THEN") {
        2
    } else if is_kw(word, "ELSE") {
        4
    } else if is_kw(word, "END") {
        8
    } else {
        0
    }
}
