// SPDX-License-Identifier: Apache-2.0
//! delta-spark's own statements (PR-D1.0, design `0.4-delta-D1.md` §2): `VACUUM`, `DESCRIBE HISTORY`
//! and `DESCRIBE DETAIL`, read while [`ParserOptions::delta_grammar`](crate::ParserOptions) is on.
//!
//! delta-spark's parser (`DeltaSqlParser.parsePlan`, v4.4.1) runs its own grammar
//! (`DeltaSqlBase.g4`) over the whole statement first. Its `statement` rule ends in `.*?`
//! (`#passThrough`), so a statement that does not match one of its alternatives to the end, one that
//! starts like a Delta statement included, goes to Spark's parser, with Spark's result and error. This
//! module is that first pass: [`parse`] answers `None` (the caller parses the statement as usual), the
//! Delta command, or the errors delta-spark's visitor raises after a full match (duplicate modifiers,
//! `LITE` with an inventory, a name of more than three parts, a number `toDouble`/`toInt` refuses).
//!
//! It has its own lexer because delta-spark's differs from Spark's: case-insensitive over an
//! upper-cased stream, ASCII letters only, no nested comments, `D`/`L`/`S`/`Y`/`BD` number suffixes
//! (no `F`), any other character a token of its own. Identifiers follow `DeltaSqlBase.g4`'s
//! `nonReserved`, which holds `(` and `)` and lacks `HISTORY`.

use crate::ast::{
    DdlName, DeltaCommand, DeltaTarget, DeltaVacuum, Ident, ObjectName, Span, VacuumInventory,
    VacuumKind, VacuumRetain,
};
use crate::error::{self, ParseError};
use crate::lexer::unescape_string;
use krishiv_common::error::{DeltaParsingIllegalTableName, DuplicateClauses, LegacyErrorTemp0035};

/// delta-spark's extension class, the `spark.sql.extensions` entry that turns its grammar on.
pub const DELTA_EXTENSION: &str = "io.delta.sql.DeltaSparkSessionExtension";

/// Whether the Delta grammar is on (design §2.3): in a build with Delta (`delta_build`), while
/// `spark.sql.extensions` is unset or a comma list naming [`DELTA_EXTENSION`]. A value that does
/// not name it, the empty string included, turns it off.
#[must_use]
pub fn delta_grammar_on(delta_build: bool, extensions: Option<&str>) -> bool {
    delta_build
        && extensions.is_none_or(|list| list.split(',').any(|e| e.trim() == DELTA_EXTENSION))
}

/// The Delta reading of `src`: `None` when it is not a Delta statement (parse it as usual).
pub(crate) fn parse(src: &str) -> Option<Result<DeltaCommand, ParseError>> {
    let toks = lex(src);
    let m = Matcher { src, t: &toks };
    m.statement()
}

/// What a token of delta-spark's lexer is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// `IDENTIFIER` or a keyword.
    Word,
    /// `BACKQUOTED_IDENTIFIER`.
    Backquoted,
    /// `STRING` (single or double quotes).
    Str,
    /// A number token.
    Num(Num),
    /// `.`.
    Dot,
    /// `-`.
    Minus,
    /// `(`.
    LParen,
    /// `)`.
    RParen,
    /// `;`.
    Semi,
    /// Anything else (operators, `UNRECOGNIZED`).
    Other,
}

/// delta-spark's number tokens, in the grammar's order (which breaks a tie in length).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Num {
    /// `BIGINT_LITERAL`, `10L`.
    BigInt,
    /// `SMALLINT_LITERAL`, `10S`.
    SmallInt,
    /// `TINYINT_LITERAL`, `10Y`.
    TinyInt,
    /// `INTEGER_VALUE`.
    Integer,
    /// `DECIMAL_VALUE`, `1.5`, `1E3`.
    Decimal,
    /// `DOUBLE_LITERAL`, `1.5D`.
    Double,
    /// `BIGDECIMAL_LITERAL`, `1BD`.
    BigDecimal,
}

/// One token that is not hidden (whitespace and comments are).
#[derive(Debug, Clone, Copy)]
struct Tok {
    kind: Kind,
    span: Span,
}

/// A character as delta-spark's `UpperCaseCharStream` hands it to the lexer (Java's
/// `Character.toUpperCase`: a simple, one-character mapping).
fn up(c: char) -> char {
    let mut u = c.to_uppercase();
    match (u.next(), u.next()) {
        (Some(a), None) => a,
        _ => c,
    }
}

/// `LETTER | DIGIT | '_'`, on the upper-cased character.
fn is_ident_char(c: char) -> bool {
    matches!(up(c), 'A'..='Z' | '0'..='9' | '_')
}

/// delta-spark's lexer over `src`, hidden tokens dropped. It never fails: what no rule matches is
/// an `UNRECOGNIZED` token of one character.
fn lex(src: &str) -> Vec<Tok> {
    let cs: Vec<char> = src.chars().collect();
    let mut offs: Vec<usize> = src.char_indices().map(|(o, _)| o).collect();
    offs.push(src.len());
    let n = cs.len();
    let at = |j: usize| cs.get(j).copied();
    let mut out = Vec::new();
    let mut unclosed_comment = false;
    // Set once a `'` / `"` string has no end.
    let mut unclosed = [false; 2];
    let mut i = 0;
    while i < n {
        let c = cs[i];
        let end = match c {
            ' ' | '\r' | '\n' | '\t' => {
                i += 1;
                continue;
            }
            '-' if at(i + 1) == Some('-') => {
                // SIMPLE_COMMENT: '--' ~[\r\n]* '\r'? '\n'?
                let mut j = i + 2;
                while at(j).is_some_and(|c| c != '\r' && c != '\n') {
                    j += 1;
                }
                if at(j) == Some('\r') {
                    j += 1;
                }
                if at(j) == Some('\n') {
                    j += 1;
                }
                i = j;
                continue;
            }
            '/' if at(i + 1) == Some('*') && !unclosed_comment => {
                // BRACKETED_COMMENT: '/*' .*? '*/', not nested; unclosed, `/` is UNRECOGNIZED.
                match (i + 2..n.saturating_sub(1)).find(|&j| cs[j] == '*' && cs[j + 1] == '/') {
                    Some(j) => {
                        i = j + 2;
                        continue;
                    }
                    None => {
                        // No `*/` after here, so none after any later `/*`: search only once.
                        unclosed_comment = true;
                        (i + 1, Kind::Other)
                    }
                }
            }
            '/' if at(i + 1) == Some('*') => (i + 1, Kind::Other),
            '\'' | '"' => {
                // After a failed scan every later quote of this kind is an escaped one, so a
                // scan from it ends the same way: search only once.
                let failed = &mut unclosed[usize::from(c == '"')];
                match (!*failed).then(|| quoted(&cs, i, c)).flatten() {
                    Some(e) => (e, Kind::Str),
                    None => {
                        *failed = true;
                        (i + 1, Kind::Other)
                    }
                }
            }
            '`' => backquoted(&cs, i).map_or((i + 1, Kind::Other), |e| (e, Kind::Backquoted)),
            '(' => (i + 1, Kind::LParen),
            ')' => (i + 1, Kind::RParen),
            ';' => (i + 1, Kind::Semi),
            '-' => (i + 1, Kind::Minus),
            _ => {
                let word = cs[i..].iter().take_while(|&&c| is_ident_char(c)).count();
                match number(&cs, i) {
                    // A number rule comes before `IDENTIFIER`, so it wins a tie.
                    Some((len, num)) if len >= word => (i + len, Kind::Num(num)),
                    _ if word > 0 => (i + word, Kind::Word),
                    _ if c == '.' => (i + 1, Kind::Dot),
                    _ => (i + 1, Kind::Other),
                }
            }
        };
        let (e, kind) = end;
        out.push(Tok {
            kind,
            span: Span::new(offs[i], offs[e]),
        });
        i = e;
    }
    out
}

/// The end of a `STRING` starting at `i` (quote `q`; a backslash escapes any character).
fn quoted(cs: &[char], i: usize, q: char) -> Option<usize> {
    let mut j = i + 1;
    while let Some(&c) = cs.get(j) {
        match c {
            c if c == q => return Some(j + 1),
            '\\' if j + 1 < cs.len() => j += 2,
            '\\' => return None,
            _ => j += 1,
        }
    }
    None
}

/// The end of a `BACKQUOTED_IDENTIFIER` starting at `i` (`` ` `` ( ~'`' | '``' )* `` ` ``).
fn backquoted(cs: &[char], i: usize) -> Option<usize> {
    let mut j = i + 1;
    while let Some(&c) = cs.get(j) {
        if c == '`' {
            if cs.get(j + 1) == Some(&'`') {
                j += 2;
            } else {
                return Some(j + 1);
            }
        } else {
            j += 1;
        }
    }
    None
}

/// The longest number token at `i` (its length in characters), ties going to the earlier rule.
fn number(cs: &[char], i: usize) -> Option<(usize, Num)> {
    let at = |j: usize| cs.get(j).map(|&c| up(c));
    let digits = |j: usize| {
        cs.get(j..)
            .map_or(0, |r| r.iter().take_while(|c| c.is_ascii_digit()).count())
    };
    // `isValidDecimal`: the next character is no letter, digit or underscore.
    let valid = |j: usize| !matches!(at(j), Some('A'..='Z' | '0'..='9' | '_'));
    // EXPONENT: 'E' [+-]? DIGIT+, the end after it.
    let exponent = |j: usize| {
        if at(j) != Some('E') {
            return None;
        }
        let k = if matches!(at(j + 1), Some('+' | '-')) {
            j + 2
        } else {
            j + 1
        };
        let d = digits(k);
        (d > 0).then_some(k + d)
    };
    let mut best: Option<(usize, Num)> = None;
    let mut offer = |end: usize, num: Num| {
        let len = end - i;
        if best.is_none_or(|(l, b)| len > l || (len == l && num < b)) {
            best = Some((len, num));
        }
    };
    let d = digits(i);
    if d > 0 {
        let e = i + d;
        offer(e, Num::Integer);
        match at(e) {
            Some('L') => offer(e + 1, Num::BigInt),
            Some('S') => offer(e + 1, Num::SmallInt),
            Some('Y') => offer(e + 1, Num::TinyInt),
            _ => {}
        }
        if let Some(x) = exponent(e) {
            offer(x, Num::Decimal);
        }
        // DIGIT+ EXPONENT? 'D' | DIGIT+ EXPONENT? 'BD', no predicate.
        for end in [Some(e), exponent(e)].into_iter().flatten() {
            if at(end) == Some('D') {
                offer(end + 1, Num::Double);
            }
            if at(end) == Some('B') && at(end + 1) == Some('D') {
                offer(end + 2, Num::BigDecimal);
            }
        }
    }
    // DECIMAL_DIGITS: DIGIT+ '.' DIGIT* | '.' DIGIT+, each form behind `isValidDecimal`.
    let fraction = if d > 0 && at(i + d) == Some('.') {
        Some(i + d + 1)
    } else if d == 0 && at(i) == Some('.') && digits(i + 1) > 0 {
        Some(i + 1)
    } else {
        None
    };
    if let Some(f) = fraction {
        let e = f + digits(f);
        for end in [Some(e), exponent(e)].into_iter().flatten() {
            if valid(end) {
                offer(end, Num::Decimal);
            }
            if at(end) == Some('D') && valid(end + 1) {
                offer(end + 1, Num::Double);
            }
            if at(end) == Some('B') && at(end + 1) == Some('D') && valid(end + 2) {
                offer(end + 2, Num::BigDecimal);
            }
        }
    }
    best
}

/// The keywords of `DeltaSqlBase.g4` that are not in its `nonReserved` rule: a word that is one of
/// them is never an identifier there.
const RESERVED: [&str; 21] = [
    "ADD",
    "ALTER",
    "COMMENT",
    "CONSTRAINT",
    "CREATE",
    "DROP",
    "FALSE",
    "HISTORY",
    "IF",
    "LOCATION",
    "NOT",
    "NULL",
    "OR",
    "REPLACE",
    "SYSTEM_TIME",
    "SYSTEM_VERSION",
    "TBLPROPERTIES",
    "TIMESTAMP",
    "TRUE",
    "VERSION",
    "WHERE",
];

/// A `VACUUM` modifier as matched, before delta-spark's checks.
enum Modifier {
    /// `LITE` / `FULL`.
    Kind(VacuumKind),
    /// `USING INVENTORY ...`.
    Inventory(VacuumInventory),
    /// `USING INVENTORY (query)`. Only the span: the text is copied for the chosen one alone.
    Query(Span),
    /// `RETAIN number HOURS`.
    Retain(VacuumRetain),
    /// `DRY RUN`.
    DryRun,
}

/// The matcher over the tokens of one statement.
struct Matcher<'a> {
    src: &'a str,
    t: &'a [Tok],
}

impl Matcher<'_> {
    fn text(&self, i: usize) -> &str {
        self.t.get(i).map_or("", |t| t.span.text(self.src))
    }

    fn kind(&self, i: usize) -> Option<Kind> {
        self.t.get(i).map(|t| t.kind)
    }

    /// Whether token `i` is the keyword `w` (upper-cased as delta-spark's stream is).
    fn word(&self, i: usize, w: &str) -> bool {
        self.kind(i) == Some(Kind::Word) && self.text(i).chars().map(up).eq(w.chars())
    }

    /// `';'* EOF` from `i`.
    fn end_at(&self, i: usize) -> bool {
        self.t
            .get(i..)
            .is_some_and(|r| r.iter().all(|t| t.kind == Kind::Semi))
    }

    /// `identifier` at `i`: an unquoted word not in [`RESERVED`], a backquoted one, or `(` / `)`
    /// (both in `nonReserved`).
    fn identifier(&self, i: usize) -> Option<Ident> {
        let t = self.t.get(i)?;
        let text = t.span.text(self.src);
        let (value, quoted) = match t.kind {
            Kind::Word => {
                let upper: String = text.chars().map(up).collect();
                if RESERVED.contains(&upper.as_str()) {
                    return None;
                }
                (text.to_owned(), false)
            }
            Kind::Backquoted => (
                text.get(1..text.len() - 1)
                    .unwrap_or_default()
                    .replace("``", "`"),
                true,
            ),
            Kind::LParen | Kind::RParen => (text.to_owned(), false),
            _ => return None,
        };
        Some(Ident {
            value,
            quoted,
            span: t.span,
        })
    }

    /// `qualifiedName` at `i` and the index after it.
    fn qualified_name(&self, i: usize) -> Option<(ObjectName, usize)> {
        let mut parts = vec![self.identifier(i)?];
        let mut j = i + 1;
        while self.kind(j) == Some(Kind::Dot) {
            let Some(part) = self.identifier(j + 1) else {
                break;
            };
            parts.push(part);
            j += 2;
        }
        let span = Span::new(self.t[i].span.start, self.t[j - 1].span.end);
        Some((ObjectName { parts, span }, j))
    }

    /// `stringLit` (`singleStringLit+`) at `i`: the strings unescaped and joined.
    fn string_lit(&self, i: usize) -> Option<(String, Span, usize)> {
        let mut j = i;
        let mut value = String::new();
        while self.kind(j) == Some(Kind::Str) {
            value.push_str(&unescape_string(self.text(j), true, false));
            j += 1;
        }
        (j > i).then(|| {
            (
                value,
                Span::new(self.t[i].span.start, self.t[j - 1].span.end),
                j,
            )
        })
    }

    /// `(path=stringLit | table=qualifiedName)` at `i`.
    fn target(&self, i: usize) -> Option<(DeltaTarget, usize)> {
        if let Some((path, span, j)) = self.string_lit(i) {
            return Some((DeltaTarget::Path { path, span }, j));
        }
        self.qualified_name(i)
            .map(|(n, j)| (DeltaTarget::Table(DdlName::Parts(n)), j))
    }

    /// `number` (`MINUS? <number token>`) at `i` and the index after it.
    fn number(&self, i: usize) -> Option<usize> {
        let j = if self.kind(i) == Some(Kind::Minus) {
            i + 1
        } else {
            i
        };
        matches!(self.kind(j), Some(Kind::Num(_))).then_some(j + 1)
    }

    fn span(&self, from: usize, to: usize) -> Span {
        Span::new(self.t[from].span.start, self.t[to - 1].span.end)
    }

    /// The statement, if one of D1's alternatives matches all of it.
    fn statement(&self) -> Option<Result<DeltaCommand, ParseError>> {
        let whole = |end: usize| self.span(0, end);
        if self.word(0, "VACUUM") {
            let (target, j) = self.target(1)?;
            let modifiers = self.modifiers(j)?;
            let end = modifiers.last().map_or(j, |(_, _, e)| *e);
            return Some(self.vacuum(target, modifiers, whole(end)));
        }
        if !(self.word(0, "DESC") || self.word(0, "DESCRIBE")) {
            return None;
        }
        if self.word(1, "DETAIL") {
            let (target, j) = self.target(2)?;
            if !self.end_at(j) {
                return None;
            }
            let span = whole(j);
            return Some(
                check_target(&target).map(|()| DeltaCommand::DescribeDetail { target, span }),
            );
        }
        if self.word(1, "HISTORY") {
            let (target, j) = self.target(2)?;
            let limit = if self.word(j, "LIMIT")
                && self.kind(j + 1) == Some(Kind::Num(Num::Integer))
                && self.end_at(j + 2)
            {
                Some(j + 1)
            } else if self.end_at(j) {
                None
            } else {
                return None;
            };
            let span = whole(limit.map_or(j, |l| l + 1));
            return Some(self.describe_history(target, limit, span));
        }
        None
    }

    /// `vacuumModifiers` from `start` to the end of the statement, each with its token range, or
    /// `None` when they do not reach it. ANTLR's choice where readings differ is kept: an inventory
    /// table name before a query, and the shortest query (`subQuery : .+?`).
    fn modifiers(&self, start: usize) -> Option<Vec<(Modifier, usize, usize)>> {
        let n = self.t.len();
        // ok[p]: the modifiers from p reach the end; good[p]: the first `)` at or after p that can
        // close an inventory query (the rest after it is ok). Filled from the end, so a long
        // statement never recurses.
        let mut ok = vec![false; n + 2];
        let mut good = vec![None; n + 2];
        // Whether only `;` follow p, carried along so a run of them is read once.
        let mut tail = true;
        for p in (start..=n).rev() {
            tail = tail && (p == n || self.kind(p) == Some(Kind::Semi));
            ok[p] = tail || self.modifier(p, &ok, &good).is_some();
            good[p] = if self.kind(p) == Some(Kind::RParen) && ok[p + 1] {
                Some(p)
            } else {
                good[p + 1]
            };
        }
        if !ok[start] {
            return None;
        }
        let mut out = Vec::new();
        let mut p = start;
        while !self.end_at(p) {
            let (m, q) = self.modifier(p, &ok, &good)?;
            out.push((m, p, q));
            p = q;
        }
        Some(out)
    }

    /// The modifier at `p` whose rest is ok, and the index after it.
    fn modifier(&self, p: usize, ok: &[bool], good: &[Option<usize>]) -> Option<(Modifier, usize)> {
        let fine = |q: usize| ok.get(q).copied().unwrap_or(false);
        if self.word(p, "LITE") || self.word(p, "FULL") {
            let kind = if self.word(p, "LITE") {
                VacuumKind::Lite
            } else {
                VacuumKind::Full
            };
            return fine(p + 1).then_some((Modifier::Kind(kind), p + 1));
        }
        if self.word(p, "USING") && self.word(p + 1, "INVENTORY") {
            if let Some((name, q)) = self.qualified_name(p + 2)
                && fine(q)
            {
                return Some((
                    Modifier::Inventory(VacuumInventory::Table(DdlName::Parts(name))),
                    q,
                ));
            }
            if self.kind(p + 2) == Some(Kind::LParen)
                && let Some(r) = good.get(p + 4).copied().flatten()
            {
                return Some((Modifier::Query(self.span(p + 3, r)), r + 1));
            }
            return None;
        }
        if self.word(p, "RETAIN")
            && let Some(q) = self.number(p + 1)
            && self.word(q, "HOURS")
        {
            let span = self.span(p + 1, q);
            // `number.getText`: the tokens joined without the hidden ones between.
            let text = (p + 1..q).map(|i| self.text(i)).collect();
            return fine(q + 1).then_some((Modifier::Retain(VacuumRetain { text, span }), q + 1));
        }
        if self.word(p, "DRY") && self.word(p + 1, "RUN") {
            return fine(p + 2).then_some((Modifier::DryRun, p + 2));
        }
        None
    }

    /// `visitVacuumTable`: its checks in its order, then the command.
    fn vacuum(
        &self,
        target: DeltaTarget,
        modifiers: Vec<(Modifier, usize, usize)>,
        span: Span,
    ) -> Result<DeltaCommand, ParseError> {
        // `withOrigin(vacuumModifiersCtx)`: the errors stand at the first modifier.
        let at = modifiers.first().zip(modifiers.last()).map_or_else(
            || Span::new(span.end, span.end),
            |(f, l)| self.span(f.1, l.2),
        );
        let count = |f: fn(&Modifier) -> bool| modifiers.iter().filter(|(m, _, _)| f(m)).count();
        type Check = (&'static str, fn(&Modifier) -> bool);
        let checks: [Check; 4] = [
            ("LITE/FULL", |m| matches!(m, Modifier::Kind(_))),
            ("INVENTORY", |m| {
                matches!(m, Modifier::Inventory(_) | Modifier::Query(_))
            }),
            ("RETAIN", |m| matches!(m, Modifier::Retain(_))),
            ("DRY RUN", |m| matches!(m, Modifier::DryRun)),
        ];
        for (clause, f) in checks {
            if count(f) > 1 {
                return Err(error::at_error(
                    DuplicateClauses {
                        clause_name: clause.to_owned(),
                    },
                    at,
                ));
            }
        }
        let mut v = DeltaVacuum {
            target,
            kind: None,
            inventory: None,
            retain: None,
            dry_run: false,
            span,
        };
        for (m, _, _) in modifiers {
            match m {
                Modifier::Kind(k) => v.kind = Some(k),
                Modifier::Inventory(i) => v.inventory = Some(i),
                Modifier::Query(span) => {
                    let text = span.text(self.src).to_owned();
                    v.inventory = Some(VacuumInventory::Query { text, span });
                }
                Modifier::Retain(r) => v.retain = Some(r),
                Modifier::DryRun => v.dry_run = true,
            }
        }
        if v.inventory.is_some() && v.kind == Some(VacuumKind::Lite) {
            return Err(error::at_error(
                LegacyErrorTemp0035 {
                    message: "Inventory option is not compatible with LITE".to_owned(),
                },
                at,
            ));
        }
        check_target(&v.target)?;
        if let Some(VacuumInventory::Table(DdlName::Parts(name))) = &v.inventory {
            check_name(name)?;
        }
        if let Some(r) = &v.retain
            && r.hours().is_none()
        {
            return Err(number_refused(&r.text, r.span));
        }
        Ok(DeltaCommand::Vacuum(v))
    }

    /// `visitDescribeDeltaHistory`: the target's check, then the limit's `toInt`.
    fn describe_history(
        &self,
        target: DeltaTarget,
        limit: Option<usize>,
        span: Span,
    ) -> Result<DeltaCommand, ParseError> {
        check_target(&target)?;
        let limit = match limit {
            None => None,
            Some(i) => {
                let text = self.text(i);
                Some(
                    text.parse::<i32>()
                        .map_err(|_| number_refused(text, self.t[i].span))?,
                )
            }
        };
        Ok(DeltaCommand::DescribeHistory {
            target,
            limit,
            span,
        })
    }
}

/// `visitTableIdentifier` of a table target.
fn check_target(target: &DeltaTarget) -> Result<(), ParseError> {
    match target {
        DeltaTarget::Table(DdlName::Parts(name)) => check_name(name),
        DeltaTarget::Table(DdlName::Dynamic(_)) | DeltaTarget::Path { .. } => Ok(()),
    }
}

/// `visitTableIdentifier`: at most three parts, else `DELTA_PARSING_ILLEGAL_TABLE_NAME` with the
/// name's text (`ctx.getText`: the parts joined by dots, backquotes taken off).
fn check_name(name: &ObjectName) -> Result<(), ParseError> {
    if name.parts.len() <= 3 {
        return Ok(());
    }
    let text = name
        .parts
        .iter()
        .map(|p| p.value.as_str())
        .collect::<Vec<_>>()
        .join(".");
    Err(error::at_error(
        DeltaParsingIllegalTableName { table_name: text },
        name.span,
    ))
}

/// A number delta-spark's visitor cannot convert (`RETAIN 10L HOURS`, `LIMIT 99999999999`): Java's
/// `NumberFormatException` reaches the user there. Until the D1 §6 Spark run shows what Spark
/// surfaces, this is `PARSE_SYNTAX_ERROR` at the literal (design §2.1's rule for a raw Java
/// exception).
fn number_refused(text: &str, span: Span) -> ParseError {
    error::syntax_error(format!("'{text}'"), String::new(), span)
}
