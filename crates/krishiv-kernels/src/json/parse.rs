// SPDX-License-Identifier: Apache-2.0
//! A strict JSON lexer with Spark's `JSONOptions` leniency flags.
//!
//! [`Lexer`] reads one JSON text: objects, arrays, strings (with the
//! escapes the flags allow), numbers (with the leading-zero rule the flags
//! choose), and the `true`/`false`/`null` literals. Whitespace is skipped;
//! comments are skipped only with `allowComments`. Anything else is
//! [`Error::Malformed`], which every caller maps to a SQL `NULL` (Spark's
//! `PERMISSIVE` mode). Nesting deeper than [`MAX_JSON_DEPTH`] (Jackson's
//! default) is malformed too, so every recursive walk below stays bounded.
//!
//! All readers work straight off the lexer: values bound for Arrow are
//! never boxed into a document tree first, and navigation only materializes
//! the matched subtree.

/// The deepest JSON nesting the parser accepts (Jackson's default limit).
pub(crate) const MAX_JSON_DEPTH: usize = 1000;

/// What the lexer allows beyond strict JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LexerFlags {
    /// `allowComments`.
    pub allow_comments: bool,
    /// `allowSingleQuotes`.
    pub allow_single_quotes: bool,
    /// `allowNumericLeadingZeros`.
    pub allow_numeric_leading_zeros: bool,
    /// `allowBackslashEscapingAnyCharacter`.
    pub allow_backslash_escaping_any: bool,
    /// `allowUnquotedFieldNames`.
    pub allow_unquoted_field_names: bool,
    /// `allowUnquotedControlChars`.
    pub allow_unquoted_control_chars: bool,
    /// `allowNonNumericNumbers` (Spark's default): the `NaN`, signed
    /// `Infinity`, `+INF` and `-INF` spellings as floating-point numbers.
    pub allow_non_numeric_numbers: bool,
}

impl LexerFlags {
    /// Strict JSON.
    pub(crate) const fn strict() -> Self {
        Self {
            allow_comments: false,
            allow_single_quotes: false,
            allow_numeric_leading_zeros: false,
            allow_backslash_escaping_any: false,
            allow_unquoted_field_names: false,
            allow_unquoted_control_chars: false,
            allow_non_numeric_numbers: false,
        }
    }

    /// The flags of the Jackson factory Spark's path functions share
    /// (`get_json_object`, `json_array_length`, `json_object_keys` and
    /// `JSON_TABLE`): single quotes and unescaped control characters, for
    /// Hive compatibility.
    pub(crate) const fn path_functions() -> Self {
        Self {
            allow_single_quotes: true,
            allow_unquoted_control_chars: true,
            ..Self::strict()
        }
    }
}

std::thread_local! {
    /// Whether this thread is a big-stack thread a row moved to ([`per_row`], [`on_own_stack`]):
    /// a walk there never moves again.
    static ON_BIG_STACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether a walk on this thread could not start a big-stack thread ([`moved`]) since
    /// [`per_row`] last cleared it: the row is then [`Error::NoThread`], even when the walk turned
    /// the error it saw into a `NULL` or a skipped value.
    static NO_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether this thread runs a batch [`per_batch`] found shallow: [`per_row`] then skips its
    /// own [`nests`] scan, which would find the same.
    static SHALLOW_BATCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Marks this thread as running a shallow batch ([`SHALLOW_BATCH`]) until it is dropped.
struct ShallowBatch;

impl ShallowBatch {
    fn enter() -> Self {
        SHALLOW_BATCH.with(|b| b.set(true));
        Self
    }
}

impl Drop for ShallowBatch {
    fn drop(&mut self) {
        SHALLOW_BATCH.with(|b| b.set(false));
    }
}

/// Runs one batch of walks over the row texts of `json`: once on a big stack when any row nests
/// [`krishiv_common::stack::STEP`] containers, else on the current stack. So a batch starts at
/// most one thread, however many of its rows are deep (Fable on #1168: one thread per deep row
/// cost 0.09 ms a row, and `STEP` is 8 on Windows). Each row still goes through [`per_row`],
/// which on the big stack runs it at once. When no thread can be started the batch is the query
/// error [`no_thread_error`] and does not run.
pub(crate) fn per_batch<T: Send>(
    json: &arrow_array::StringArray,
    batch: impl FnOnce() -> Result<T, krishiv_common::error::KrishivError> + Send,
) -> Result<T, krishiv_common::error::KrishivError> {
    if ON_BIG_STACK.with(std::cell::Cell::get) || SHALLOW_BATCH.with(std::cell::Cell::get) {
        return batch();
    }
    if json
        .iter()
        .flatten()
        .any(|text| nests(text, krishiv_common::stack::STEP))
    {
        moved(|| Ok::<_, Error>(batch())).unwrap_or_else(|_| Err(no_thread_error()))
    } else {
        let _shallow = ShallowBatch::enter();
        batch()
    }
}

/// A closure [`moved`] hands to the thread starter.
type Moved<'a, T, E> = Box<dyn FnOnce() -> Option<Result<T, E>> + Send + 'a>;

/// Runs `f` on a new big stack ([`krishiv_common::stack::on_big_stack`]) marked as one;
/// [`Error::NoThread`] when no thread can be started.
fn moved<T: Send, E: From<Error> + Send>(f: impl FnOnce() -> Result<T, E> + Send) -> Result<T, E> {
    #[cfg(test)]
    if FAIL_STARTS.with(std::cell::Cell::get) {
        return moved_with(f, |g: Moved<'_, T, E>| {
            drop(g);
            None
        });
    }
    moved_with(f, |g: Moved<'_, T, E>| {
        krishiv_common::stack::on_big_stack(g)
    })
}

/// [`moved`] with the thread starter `start`, which runs the closure it is given on a new thread
/// and returns its value, or drops it unrun and returns `None` when no thread can be started.
/// `f` never runs on the current stack instead: a walk that kept failing to move would go on
/// down to [`MAX_JSON_DEPTH`] there and overflow it (CodeRabbit on #1168). The failure is
/// [`Error::NoThread`] and marks the thread ([`NO_THREAD`]) for [`per_row`].
fn moved_with<'a, T: Send + 'a, E: From<Error> + Send + 'a>(
    f: impl FnOnce() -> Result<T, E> + Send + 'a,
    start: impl FnOnce(Moved<'_, T, E>) -> Option<Option<Result<T, E>>>,
) -> Result<T, E> {
    #[cfg(test)]
    MOVES.with(|m| m.set(m.get().wrapping_add(1)));
    let mut slot = Some(f);
    let taken = &mut slot;
    let ran = start(Box::new(move || {
        ON_BIG_STACK.with(|b| b.set(true));
        taken.take().map(|f| f())
    }))
    .flatten();
    if let Some(out) = ran {
        out
    } else {
        // No thread started, or (no starter does this) one took `f` and gave nothing back.
        NO_THREAD.with(|b| b.set(true));
        Err(Error::NoThread.into())
    }
}

/// The query error of a row that is [`Error::NoThread`]: the host is out of threads or memory,
/// so the row has no answer (never a `NULL`).
pub(crate) fn no_thread_error() -> krishiv_common::error::KrishivError {
    krishiv_common::error::InternalError {
        message: "cannot start a thread for a deeply nested JSON value".to_owned(),
    }
    .into()
}

#[cfg(test)]
std::thread_local! {
    /// How many times this thread moved a walk to a big stack (tests count threads with it).
    pub(crate) static MOVES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Makes every [`moved`] on this thread fail to start its thread (tests of [`Error::NoThread`]).
    pub(crate) static FAIL_STARTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs one row's walk over `text`: on the current stack when the text nests fewer than
/// [`krishiv_common::stack::STEP`] containers, else once on a big stack, where no level of the
/// walk moves again ([`on_own_stack`]). So a row starts at most one thread, however many values
/// sit at a deep level. A row any of whose levels could not move ([`moved`]) is
/// [`Error::NoThread`], whatever the walk made of it.
pub(crate) fn per_row<T: Send, E: From<Error> + Send>(
    text: &str,
    row: impl FnOnce() -> Result<T, E> + Send,
) -> Result<T, E> {
    if ON_BIG_STACK.with(std::cell::Cell::get) {
        return row();
    }
    NO_THREAD.with(|b| b.set(false));
    let out =
        if !SHALLOW_BATCH.with(std::cell::Cell::get) && nests(text, krishiv_common::stack::STEP) {
            moved(row)
        } else {
            row()
        };
    if NO_THREAD.with(|b| b.replace(false)) {
        Err(Error::NoThread.into())
    } else {
        out
    }
}

/// Whether `text` opens `limit` containers inside one another, skipping quoted strings (double
/// or single quotes, backslash escapes) and `allowComments` comments (`//` to the end of the
/// line, `/* */`), so a quote in a comment hides no nesting (Fable on #1168). A bracket the
/// lexer would read differently (in a text that is not JSON, where a `/` outside a string is
/// malformed) only moves the row to a big stack when it need not, or leaves it to
/// [`on_own_stack`]'s moves: never a different result.
fn nests(text: &str, limit: usize) -> bool {
    let bytes = text.as_bytes();
    let mut depth = 0_usize;
    let mut quote = None;
    let mut escaped = false;
    let mut i = 0_usize;
    while let Some(&b) = bytes.get(i) {
        i = i.saturating_add(1);
        if b == b'/' && quote.is_none() {
            match bytes.get(i) {
                Some(b'/') => {
                    i = bytes
                        .get(i..)
                        .and_then(|rest| rest.iter().position(|&c| matches!(c, b'\n' | b'\r')))
                        .map_or(bytes.len(), |end| i.saturating_add(end));
                }
                Some(b'*') => {
                    i = bytes
                        .get(i.saturating_add(1)..)
                        .and_then(|rest| rest.windows(2).position(|w| w == b"*/"))
                        .map_or(bytes.len(), |end| {
                            i.saturating_add(1).saturating_add(end).saturating_add(2)
                        });
                }
                _ => {}
            }
            continue;
        }
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                quote = None;
            }
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'[' | b'{' => {
                depth = depth.saturating_add(1);
                if depth >= limit {
                    return true;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    false
}

/// Runs `walk`, one level `depth` containers deep of a recursive walk over a document. A row
/// [`per_row`] moved to a big stack runs every level there. Otherwise (a walk not started through
/// [`per_row`], or a row whose nesting it underestimated) every
/// [`krishiv_common::stack::STEP`] levels move to a big stack, where the walk then stays, so a walk
/// down to [`MAX_JSON_DEPTH`] never overflows the caller's stack (sanitizer and debug builds
/// overflowed the 2 MiB stack of a test thread). When no thread can be started the level is
/// [`Error::NoThread`] and does not run.
pub(crate) fn on_own_stack<T: Send, E: From<Error> + Send>(
    depth: usize,
    walk: impl FnOnce() -> Result<T, E> + Send,
) -> Result<T, E> {
    if depth > 0
        && depth.checked_rem(krishiv_common::stack::STEP) == Some(0)
        && !ON_BIG_STACK.with(std::cell::Cell::get)
    {
        moved(walk)
    } else {
        walk()
    }
}

/// Why a text is not the JSON the caller wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Error {
    /// Malformed JSON (what every caller maps to a SQL `NULL`).
    Malformed,
    /// Nesting past [`MAX_JSON_DEPTH`].
    TooDeep,
    /// A deep level could not start the big-stack thread it runs on ([`on_own_stack`]): a query
    /// error ([`no_thread_error`]), never a `NULL`.
    NoThread,
}

/// A JSON string with its quotes, validated but not unescaped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawStr<'a> {
    /// The string with its quotes (single quotes kept as written).
    pub raw: &'a str,
    /// The quote character.
    pub quote: u8,
}

impl<'a> RawStr<'a> {
    /// The string's value, unescaped; `None` for a bad escape or a lone
    /// surrogate. With `allowBackslashEscapingAnyCharacter` any other escaped
    /// character is the character itself (as `skip_escape` accepts it). An
    /// escaped single quote is a quote: the lexer accepted it only in a
    /// single-quoted string, with `allowSingleQuotes` or with the flag above.
    pub(crate) fn unescape(&self, allow_backslash_escaping_any: bool) -> Option<String> {
        unescape(self.raw, allow_backslash_escaping_any, None)
    }

    /// [`Self::unescape`] for a string value `from_json` reads: a lone surrogate is `?`, as
    /// Spark's strings keep it.
    pub(crate) fn unescape_value(&self, allow_backslash_escaping_any: bool) -> Option<String> {
        unescape(self.raw, allow_backslash_escaping_any, Some('?'))
    }

    /// The string's value as UTF-16 units, as Java holds it (a lone surrogate
    /// stays); `None` for a bad escape.
    pub(crate) fn utf16(&self) -> Option<Vec<u16>> {
        let body = self.raw.get(1..self.raw.len().checked_sub(1)?)?;
        let mut out = Vec::with_capacity(body.len());
        let mut chars = body.chars();
        let mut buffer = [0_u16; 2];
        while let Some(c) = chars.next() {
            if c != '\\' {
                out.extend_from_slice(c.encode_utf16(&mut buffer));
                continue;
            }
            let escaped = match chars.next()? {
                'b' => '\u{8}',
                'f' => '\u{c}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'u' => {
                    let hex: String = chars.by_ref().take(4).collect();
                    if hex.len() != 4 {
                        return None;
                    }
                    out.push(u16::from_str_radix(&hex, 16).ok()?);
                    continue;
                }
                other => other,
            };
            out.extend_from_slice(escaped.encode_utf16(&mut buffer));
        }
        Some(out)
    }
}

/// The lexer over one JSON text.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Lexer<'a> {
    /// The whole text (for sub-lexers over value spans).
    text: &'a str,
    bytes: &'a [u8],
    /// The next unread byte.
    pub pos: usize,
    flags: LexerFlags,
}

/// One token: punctuation, or a borrowed literal, string or number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Token<'a> {
    /// `{`.
    OpenBrace,
    /// `}`.
    CloseBrace,
    /// `[`.
    OpenBracket,
    /// `]`.
    CloseBracket,
    /// `,`.
    Comma,
    /// `:`.
    Colon,
    /// A string with its quotes.
    Str(RawStr<'a>),
    /// A number as written, and whether it is floating-point.
    Num(&'a str, bool),
    /// `true` or `false`.
    Bool(bool),
    /// `null`.
    Null,
}

impl<'a> Lexer<'a> {
    /// Lexes `text` with `flags`.
    pub(crate) const fn new(text: &'a str, flags: LexerFlags) -> Self {
        Self {
            text,
            bytes: text.as_bytes(),
            pos: 0,
            flags,
        }
    }

    /// The whole text this lexer reads.
    pub(crate) const fn text(&self) -> &'a str {
        self.text
    }

    /// The value of a quoted `raw`, with this lexer's escaping rules.
    pub(crate) fn unescape(&self, raw: RawStr<'a>) -> Option<String> {
        raw.unescape(self.flags.allow_backslash_escaping_any)
    }

    /// The unread bytes.
    fn rest(&self) -> &'a [u8] {
        self.bytes.get(self.pos..).unwrap_or_default()
    }

    /// Skips whitespace and (with `allowComments`) comments.
    pub(crate) fn skip_trivia(&mut self) -> Result<(), Error> {
        loop {
            let mut i = self.pos;
            while let Some(&b) = self.bytes.get(i) {
                if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                    i = i.saturating_add(1);
                } else {
                    break;
                }
            }
            self.pos = i;
            if !self.flags.allow_comments || self.rest().first() != Some(&b'/') {
                return Ok(());
            }
            let second = self.rest().get(1).copied().unwrap_or(0);
            if second == b'/' {
                self.pos = self.pos.saturating_add(2);
                while let Some(&b) = self.bytes.get(self.pos) {
                    if matches!(b, b'\n' | b'\r') {
                        break;
                    }
                    self.pos = self.pos.saturating_add(1);
                }
            } else if second == b'*' {
                self.pos = self.pos.saturating_add(2);
                // The `*` of the opening `/*` does not close it: `/*/` is still open (Jackson,
                // checked on Spark 4.2.0).
                let body = self.pos;
                loop {
                    match self.bytes.get(self.pos).copied() {
                        None => return Err(Error::Malformed),
                        Some(b'/')
                            if self.pos > body
                                && self.bytes.get(self.pos.saturating_sub(1)) == Some(&b'*') =>
                        {
                            self.pos = self.pos.saturating_add(1);
                            break;
                        }
                        Some(_) => self.pos = self.pos.saturating_add(1),
                    }
                }
            } else {
                return Err(Error::Malformed);
            }
        }
    }

    /// The next token, with leading trivia skipped.
    pub(crate) fn next(&mut self) -> Result<Option<Token<'a>>, Error> {
        self.skip_trivia()?;
        let Some(&b) = self.bytes.get(self.pos) else {
            return Ok(None);
        };
        // Single-byte punctuation advances here; the sub-parsers (strings,
        // numbers, literals) position the cursor themselves.
        let bump = |this: &mut Self| {
            this.pos = this.pos.saturating_add(1);
        };
        match b {
            b'{' => {
                bump(self);
                Ok(Some(Token::OpenBrace))
            }
            b'}' => {
                bump(self);
                Ok(Some(Token::CloseBrace))
            }
            b'[' => {
                bump(self);
                Ok(Some(Token::OpenBracket))
            }
            b']' => {
                bump(self);
                Ok(Some(Token::CloseBracket))
            }
            b',' => {
                bump(self);
                Ok(Some(Token::Comma))
            }
            b':' => {
                bump(self);
                Ok(Some(Token::Colon))
            }
            b'"' => Ok(Some(Token::Str(self.string(b'"')?))),
            b'\'' if self.flags.allow_single_quotes => Ok(Some(Token::Str(self.string(b'\'')?))),
            b'-' => {
                if let Some(token) = self.non_numeric_if_allowed()? {
                    return Ok(Some(token));
                }
                Ok(Some(self.number()?))
            }
            b'+' | b'N' | b'I' => match self.non_numeric_if_allowed()? {
                Some(token) => Ok(Some(token)),
                None => Err(Error::Malformed),
            },
            b'0'..=b'9' => Ok(Some(self.number()?)),
            b't' => Ok(Some(self.literal("true", Token::Bool(true))?)),
            b'f' => Ok(Some(self.literal("false", Token::Bool(false))?)),
            b'n' => Ok(Some(self.literal("null", Token::Null)?)),
            _ => Err(Error::Malformed),
        }
    }

    /// Peeks at the next token without consuming it.
    pub(crate) fn peek(&mut self) -> Result<Option<Token<'a>>, Error> {
        let pos = self.pos;
        let token = self.next()?;
        self.pos = pos;
        Ok(token)
    }

    /// Whether the next token is `token` (consumed when it is).
    pub(crate) fn eat(&mut self, token: Token<'a>) -> Result<bool, Error> {
        let pos = self.pos;
        let hit = match self.next()? {
            Some(t) => token_kind(t) == token_kind(token),
            None => false,
        };
        if !hit {
            self.pos = pos;
        }
        Ok(hit)
    }

    /// Whether the next non-trivia byte is `b` (consumed when it is). Unlike
    /// [`Self::eat`], this never lexes a token, so it stays `Ok(false)` when
    /// an unquoted field name comes next (which is not a token).
    pub(crate) fn eat_byte(&mut self, b: u8) -> Result<bool, Error> {
        self.skip_trivia()?;
        if self.bytes.get(self.pos).copied() == Some(b) {
            self.pos = self.pos.saturating_add(1);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// A `true`/`false`/`null` literal: the keyword must end there.
    fn literal(&mut self, word: &str, token: Token<'a>) -> Result<Token<'a>, Error> {
        let end = self.pos.saturating_add(word.len());
        if self.bytes.get(self.pos..end) != Some(word.as_bytes()) {
            return Err(Error::Malformed);
        }
        if self
            .bytes
            .get(end)
            .copied()
            .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(Error::Malformed);
        }
        self.pos = end;
        Ok(token)
    }

    /// A number at the cursor: validated, with its float flag.
    fn number(&mut self) -> Result<Token<'a>, Error> {
        let start = self.pos;
        let mut i = start;
        let byte = |i: usize| self.bytes.get(i).copied().unwrap_or(0);
        if byte(i) == b'-' {
            i = i.saturating_add(1);
        }
        let int_start = i;
        while byte(i).is_ascii_digit() {
            i = i.saturating_add(1);
        }
        if i == int_start {
            return Err(Error::Malformed);
        }
        let digits = self.bytes.get(int_start..i).unwrap_or_default();
        if !self.flags.allow_numeric_leading_zeros
            && digits.len() > 1
            && digits.first() == Some(&b'0')
        {
            return Err(Error::Malformed);
        }
        let mut is_float = false;
        if byte(i) == b'.' {
            is_float = true;
            i = i.saturating_add(1);
            let frac = i;
            while byte(i).is_ascii_digit() {
                i = i.saturating_add(1);
            }
            if i == frac {
                return Err(Error::Malformed);
            }
        }
        if matches!(byte(i), b'e' | b'E') {
            is_float = true;
            i = i.saturating_add(1);
            if matches!(byte(i), b'+' | b'-') {
                i = i.saturating_add(1);
            }
            let exp = i;
            while byte(i).is_ascii_digit() {
                i = i.saturating_add(1);
            }
            if i == exp {
                return Err(Error::Malformed);
            }
        }
        let text = self.bytes.get(start..i).unwrap_or_default();
        let text = core::str::from_utf8(text).map_err(|_| Error::Malformed)?;
        self.pos = i;
        Ok(Token::Num(text, is_float))
    }

    /// A non-numeric number (`NaN`, `Infinity`, `+INF` or `-INF`) at the
    /// cursor when the flag allows it: the token, or `None` when the
    /// cursor is not on one.
    fn non_numeric_if_allowed(&mut self) -> Result<Option<Token<'a>>, Error> {
        if self.flags.allow_non_numeric_numbers {
            self.non_numeric()
        } else {
            Ok(None)
        }
    }

    /// A non-numeric number (`NaN`, `Infinity`, `+INF` or `-INF`) at the
    /// cursor: the token, or `None` when the cursor is not on one. Longer
    /// spellings win (`+Infinity` before `+INF`), and the word must end
    /// there, as a literal's must.
    fn non_numeric(&mut self) -> Result<Option<Token<'a>>, Error> {
        for word in ["+Infinity", "-Infinity", "+INF", "-INF", "Infinity", "NaN"] {
            let end = self.pos.saturating_add(word.len());
            if self.bytes.get(self.pos..end) != Some(word.as_bytes()) {
                continue;
            }
            if self
                .bytes
                .get(end)
                .copied()
                .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(Error::Malformed);
            }
            let text = self.bytes.get(self.pos..end).unwrap_or_default();
            let text = core::str::from_utf8(text).map_err(|_| Error::Malformed)?;
            self.pos = end;
            return Ok(Some(Token::Num(text, true)));
        }
        Ok(None)
    }

    /// A string at the cursor (the cursor is on `quote`): validated, with
    /// its quotes.
    fn string(&mut self, quote: u8) -> Result<RawStr<'a>, Error> {
        let start = self.pos;
        let mut i = start.saturating_add(1);
        loop {
            match self.bytes.get(i).copied() {
                None => return Err(Error::Malformed),
                Some(b) if b == quote => {
                    let end = i.saturating_add(1);
                    let raw = self.bytes.get(start..end).unwrap_or_default();
                    let raw = core::str::from_utf8(raw).map_err(|_| Error::Malformed)?;
                    check_escapes(raw, quote, self.flags)?;
                    self.pos = end;
                    return Ok(RawStr { raw, quote });
                }
                Some(b'\\') => {
                    i = skip_escape(self.bytes, i, quote, self.flags)?;
                }
                Some(b) if b < 0x20 && !self.flags.allow_unquoted_control_chars => {
                    return Err(Error::Malformed);
                }
                Some(_) => i = i.saturating_add(1),
            }
        }
    }

    /// The raw text of one object key (quoted or bare); the caller compares
    /// or hashes it.
    pub(crate) fn raw_key(&mut self) -> Result<RawKey<'a>, Error> {
        self.skip_trivia()?;
        let quote = self.bytes.get(self.pos).copied().unwrap_or(0);
        if quote == b'"' || (quote == b'\'' && self.flags.allow_single_quotes) {
            return Ok(RawKey::Quoted(self.string(quote)?));
        }
        if self.flags.allow_unquoted_field_names {
            let start = self.pos;
            self.skip_bare_word()?;
            let word = self.bytes.get(start..self.pos).unwrap_or_default();
            let word = core::str::from_utf8(word).map_err(|_| Error::Malformed)?;
            return Ok(RawKey::Bare(word));
        }
        Err(Error::Malformed)
    }

    /// Skips a bare (unquoted) field name.
    fn skip_bare_word(&mut self) -> Result<(), Error> {
        let mut len = 0_usize;
        while let Some(&b) = self.bytes.get(self.pos) {
            if b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80 {
                self.pos = self.pos.saturating_add(1);
                len = len.saturating_add(1);
            } else {
                break;
            }
        }
        if len == 0 {
            Err(Error::Malformed)
        } else {
            Ok(())
        }
    }

    /// Skips one JSON value; the cursor is before its first token. A
    /// structural token (`}`, `]`, `,`, `:`) is not a value. Nesting past
    /// [`MAX_JSON_DEPTH`] is [`Error::TooDeep`].
    pub(crate) fn skip_value(&mut self) -> Result<(), Error> {
        self.skip_value_at(0)
    }

    /// [`Self::skip_value`] with the current nesting depth.
    pub(crate) fn skip_value_at(&mut self, depth: usize) -> Result<(), Error> {
        on_own_stack(depth, || self.skip_value_here(depth))
    }

    /// [`Self::skip_value_at`] on the current stack.
    fn skip_value_here(&mut self, depth: usize) -> Result<(), Error> {
        if depth > MAX_JSON_DEPTH {
            return Err(Error::TooDeep);
        }
        match self.next()? {
            Some(Token::OpenBrace | Token::OpenBracket) => self.skip_container(depth),
            // Only scalars skip as one token; a structural token is not
            // a value (`[1, }]` is malformed, not a two-element array).
            Some(Token::Str(_) | Token::Num(_, _) | Token::Bool(_) | Token::Null) => Ok(()),
            None | Some(_) => Err(Error::Malformed),
        }
    }

    /// The rest of an object or array whose opening token was just read, at nesting `depth`. Its
    /// own function so that [`Self::skip_value_at`]'s frame stays small: the walk recurses up to
    /// [`MAX_JSON_DEPTH`] deep and must fit a 2 MiB thread stack, also in sanitizer and debug builds.
    #[inline(never)]
    fn skip_container(&mut self, depth: usize) -> Result<(), Error> {
        let brace = self.bytes.get(self.pos.saturating_sub(1)).copied() == Some(b'{');
        loop {
            self.skip_trivia()?;
            let b = self.bytes.get(self.pos).copied();
            if brace && b == Some(b'}') || !brace && b == Some(b']') {
                self.pos = self.pos.saturating_add(1);
                return Ok(());
            }
            if brace {
                self.skip_key()?;
                self.skip_trivia()?;
                if self.bytes.get(self.pos).copied() != Some(b':') {
                    return Err(Error::Malformed);
                }
                self.pos = self.pos.saturating_add(1);
            }
            self.skip_value_at(depth.saturating_add(1))?;
            self.skip_trivia()?;
            match self.bytes.get(self.pos).copied() {
                Some(b',') => self.pos = self.pos.saturating_add(1),
                Some(b) if brace && b == b'}' || !brace && b == b']' => {
                    self.pos = self.pos.saturating_add(1);
                    return Ok(());
                }
                _ => return Err(Error::Malformed),
            }
        }
    }

    /// Skips one object key (a string, or a bare word with
    /// `allowUnquotedFieldNames`).
    pub(crate) fn skip_key(&mut self) -> Result<(), Error> {
        match self.raw_key()? {
            RawKey::Quoted(_) | RawKey::Bare(_) => Ok(()),
        }
    }
}

/// One object key: quoted (with its quotes) or bare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RawKey<'a> {
    /// A quoted key.
    Quoted(RawStr<'a>),
    /// A bare key (only with `allowUnquotedFieldNames`).
    Bare(&'a str),
}

/// The punctuation kind of a token.
fn token_kind(token: Token<'_>) -> u8 {
    match token {
        Token::OpenBrace => 0,
        Token::CloseBrace => 1,
        Token::OpenBracket => 2,
        Token::CloseBracket => 3,
        Token::Comma => 4,
        Token::Colon => 5,
        Token::Str(_) => 6,
        Token::Num(_, _) => 7,
        Token::Bool(_) => 8,
        Token::Null => 9,
    }
}

/// Validates the escapes of `raw` (with `quote`) without unescaping.
fn check_escapes(raw: &str, quote: u8, flags: LexerFlags) -> Result<(), Error> {
    let bytes = raw.as_bytes();
    let mut i = 1_usize;
    let end = bytes.len().saturating_sub(1);
    while i < end {
        match bytes.get(i).copied().unwrap_or(0) {
            b'\\' => {
                i = skip_escape(bytes, i, quote, flags)?;
            }
            _ => i = i.saturating_add(1),
        }
    }
    Ok(())
}

/// The index after the escape at `i` (which is a backslash).
fn skip_escape(bytes: &[u8], i: usize, quote: u8, flags: LexerFlags) -> Result<usize, Error> {
    let esc = bytes.get(i.saturating_add(1)).copied().unwrap_or(0);
    let simple = matches!(esc, b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't')
        // Jackson's `ALLOW_SINGLE_QUOTES` also allows `\'` in a
        // double-quoted string.
        || (esc == b'\'' && (quote == b'\'' || flags.allow_single_quotes));
    if simple {
        return Ok(i.saturating_add(2));
    }
    if esc == b'u' {
        for k in 0..4_usize {
            if !bytes
                .get(i.saturating_add(2).saturating_add(k))
                .copied()
                .unwrap_or(0)
                .is_ascii_hexdigit()
            {
                return Err(Error::Malformed);
            }
        }
        return Ok(i.saturating_add(6));
    }
    if flags.allow_backslash_escaping_any && esc != 0 {
        return Ok(i.saturating_add(2));
    }
    Err(Error::Malformed)
}

/// The value of a non-numeric number spelling (`None` for anything else).
#[must_use]
pub(crate) fn non_numeric_value(raw: &str) -> Option<f64> {
    Some(match raw {
        "NaN" => f64::NAN,
        "+INF" | "Infinity" | "+Infinity" => f64::INFINITY,
        "-INF" | "-Infinity" => f64::NEG_INFINITY,
        _ => return None,
    })
}

/// The low surrogate escape at the start of `rest` and the text after it.
fn low_surrogate(rest: &str) -> Option<(u16, &str)> {
    let escape = rest.strip_prefix("\\u")?;
    let low = u16::try_from(u32::from_str_radix(escape.get(..4)?, 16).ok()?).ok()?;
    (0xDC00..0xE000)
        .contains(&low)
        .then(|| Some((low, escape.get(4..)?)))?
}

/// Unescapes the quoted `raw`; `None` for a bad escape, or for a lone
/// surrogate unless `lone` stands in for it. With `allow_backslash_escaping_any`
/// any other escaped character is the character itself.
fn unescape(raw: &str, allow_backslash_escaping_any: bool, lone: Option<char>) -> Option<String> {
    let bytes = raw.as_bytes();
    let body = bytes.get(1..bytes.len().saturating_sub(1))?;
    if !body.contains(&b'\\') {
        return core::str::from_utf8(body).ok().map(str::to_owned);
    }
    let text = core::str::from_utf8(body).ok()?;
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next()? {
            '"' => out.push('"'),
            '\\' => out.push('\\'),
            '/' => out.push('/'),
            'b' => out.push('\u{8}'),
            'f' => out.push('\u{c}'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            '\'' => out.push('\''),
            'u' => {
                let hex: String = chars.by_ref().take(4).collect();
                if hex.len() != 4 {
                    return None;
                }
                let unit = u32::from_str_radix(&hex, 16).ok()?;
                let high = u16::try_from(unit).ok()?;
                if (0xD800..0xDC00).contains(&high)
                    && let Some((low, after)) = low_surrogate(chars.as_str())
                {
                    chars = after.chars();
                    let scalar = 0x10000_u32
                        .checked_add(u32::from(high).checked_sub(0xD800)?.checked_mul(0x400)?)?
                        .checked_add(u32::from(low).checked_sub(0xDC00)?)?;
                    out.push(char::from_u32(scalar)?);
                } else if (0xD800..0xE000).contains(&high) {
                    out.push(lone?);
                } else {
                    out.push(char::from_u32(u32::from(high))?);
                }
            }
            other if allow_backslash_escaping_any => out.push(other),
            _ => return None,
        }
    }
    Some(out)
}

#[cfg(test)]
mod stack_tests {
    use std::sync::Arc;

    use arrow_array::{Array, Int32Array, StringArray};

    use super::{
        Error, FAIL_STARTS, Lexer, LexerFlags, MOVES, NO_THREAD, ON_BIG_STACK, SHALLOW_BATCH,
        moved_with, nests, on_own_stack, per_row,
    };
    use krishiv_common::stack::STEP;

    fn moves() -> usize {
        MOVES.with(std::cell::Cell::get)
    }

    /// A text `levels` arrays deep whose innermost array holds `width` scalars.
    fn deep_and_wide(levels: usize, width: usize) -> String {
        let inner = vec!["1"; width].join(",");
        format!("{}{inner}{}", "[".repeat(levels), "]".repeat(levels))
    }

    /// Fable reviews of #1168 row 2: a deep level with many values moved to a new thread per
    /// value, then each deep row to its own thread. Now a batch moves at most once, and the result
    /// is unchanged.
    #[test]
    fn a_batch_of_deep_rows_moves_once() -> Result<(), String> {
        // Any width shows a move per value as that many moves; Miri walks 100,000 values for over
        // 30 minutes (the miri-kernels job's budget is 45), so it checks a narrower level.
        let width = if cfg!(miri) { 200 } else { 100_000 };
        let text = deep_and_wide(STEP + 1, width);
        let json = StringArray::from(vec![text.as_str(), text.as_str(), "[1]"]);
        let before = moves();
        let got = crate::json::get_json_object(&json, &StringArray::from(vec!["$"; 3]))
            .map_err(|e| e.to_string())?;
        assert_eq!(
            moves() - before,
            1,
            "one move for the batch, not per deep row"
        );
        let got = got
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("not a string array")?;
        assert_eq!(got.value(0), text);
        assert_eq!(got.value(2), "[1]");
        let before = moves();
        let lengths = crate::json::json_array_length(&json).map_err(|e| e.to_string())?;
        assert_eq!(moves() - before, 1);
        let lengths = lengths
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("not an int array")?;
        assert_eq!(lengths.value(0), 1);
        Ok(())
    }

    /// CodeRabbit on #1168: with `allowComments`, a quote inside a comment hid the brackets after
    /// it from `nests`, so the row stayed on the caller's stack and moved once per value of its
    /// deep level. It moves once, as the comment-free control does.
    #[test]
    fn a_comment_hides_no_nesting() -> Result<(), Error> {
        let width = if cfg!(miri) { 20 } else { 1_000 };
        let flags = super::LexerFlags {
            allow_comments: true,
            ..super::LexerFlags::strict()
        };
        // The values sit at depth `STEP`, where a walk left on the caller's stack moves once each.
        let plain = deep_and_wide(STEP, width);
        for text in [
            plain.clone(),
            format!("/* ' */{plain}"),
            format!("// \"\n{plain}"),
        ] {
            let before = moves();
            per_row(&text, || super::Lexer::new(&text, flags).skip_value())?;
            assert_eq!(moves() - before, 1, "{}", &text[..12]);
        }
        Ok(())
    }

    /// A walk not started through `per_row` moves at the first `STEP` level, then stays.
    #[test]
    fn a_moved_walk_never_moves_again() -> Result<(), Error> {
        let before = moves();
        let deep = on_own_stack(STEP, || {
            on_own_stack(STEP * 2, || {
                Ok::<_, Error>(ON_BIG_STACK.with(std::cell::Cell::get))
            })
        })?;
        assert!(deep);
        assert_eq!(moves() - before, 1);
        assert_eq!(on_own_stack(STEP - 1, || Ok::<_, Error>(7))?, 7);
        assert_eq!(moves() - before, 1);
        Ok(())
    }

    /// Fable review of #1168 row 3 and CodeRabbit on it: a failed spawn ran as `TooDeep` (a
    /// NULL), then on the current stack (which a deep walk can overflow). It is now an error and
    /// `f` does not run.
    #[test]
    fn a_failed_spawn_is_an_error_and_does_not_run() {
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seen = Arc::clone(&ran);
        let out = moved_with(
            move || {
                seen.store(true, std::sync::atomic::Ordering::Relaxed);
                Ok::<_, Error>(())
            },
            |g| {
                drop(g);
                None
            },
        );
        assert_eq!(out, Err(Error::NoThread));
        assert!(!ran.load(std::sync::atomic::Ordering::Relaxed));
        // A starter that took the closure and lost its value is the one impossible case.
        let lost = moved_with(
            || Ok::<_, Error>(1),
            |g| {
                let _ = g();
                Some(None)
            },
        );
        assert_eq!(lost, Err(Error::NoThread));
        NO_THREAD.with(|b| b.set(false));
    }

    /// A row whose walk swallowed a failed move (into a `NULL` or a skip) is still `NoThread`.
    #[test]
    fn per_row_reports_a_swallowed_failed_move() {
        let out = per_row("[1]", || {
            NO_THREAD.with(|b| b.set(true));
            Ok::<_, Error>(1)
        });
        assert_eq!(out, Err(Error::NoThread));
        assert_eq!(per_row("[1]", || Ok::<_, Error>(2)), Ok(2));
    }

    /// CodeRabbit on #1168: with every thread start failing, documents nested to the limit on a
    /// small stack end in the query error (no overflow, no `NULL`), and shallow rows still work.
    #[test]
    fn failing_starts_on_a_small_stack_are_query_errors() -> Result<(), String> {
        let run = || -> Result<(), String> {
            FAIL_STARTS.with(|b| b.set(true));
            let deepest = deep_and_wide(super::MAX_JSON_DEPTH, 1);
            let json = StringArray::from(vec![deepest.as_str()]);
            let path = StringArray::from(vec!["$"]);
            for got in [
                crate::json::get_json_object(&json, &path).map(drop),
                crate::json::json_array_length(&json).map(drop),
                crate::json::json_object_keys(&json).map(drop),
            ] {
                let e = got.err().ok_or("a failed start gave an answer")?;
                assert!(e.to_string().contains("cannot start a thread"), "{e}");
            }
            // A level the row did not move (its nesting underestimated) fails the same way.
            assert_eq!(
                on_own_stack(STEP, || Ok::<_, Error>(())),
                Err(Error::NoThread)
            );
            NO_THREAD.with(|b| b.set(false));
            let shallow = StringArray::from(vec!["[1,[2]]"]);
            let lengths = crate::json::json_array_length(&shallow).map_err(|e| e.to_string())?;
            assert_eq!(lengths.len(), 1);
            Ok(())
        };
        std::thread::Builder::new()
            .stack_size(256 << 10)
            .spawn(run)
            .map_err(|e| e.to_string())?
            .join()
            .map_err(|_| "the small-stack thread panicked".to_owned())?
    }

    #[test]
    fn nests_skips_strings_and_counts_depth() {
        assert!(nests(&"[".repeat(STEP), STEP));
        assert!(!nests(&"[".repeat(STEP - 1), STEP));
        assert!(!nests(&"[]".repeat(STEP * 4), STEP));
        let quoted = format!("[\"{}\"]", "[".repeat(STEP));
        assert!(!nests(&quoted, STEP));
        let single = format!("['{}']", "{".repeat(STEP));
        assert!(!nests(&single, STEP));
        let escaped = format!("[\"\\\"{}\"]", "[".repeat(STEP));
        assert!(!nests(&escaped, STEP));
        assert!(nests(&format!("{{\"a\":{}", "[".repeat(STEP - 1)), STEP));
        // A quote inside a comment does not hide the brackets after it (with `allowComments`
        // the lexer walks them), and brackets inside a comment do not count.
        let deep = "[".repeat(STEP);
        assert!(nests(&format!("/* ' */{deep}"), STEP));
        assert!(nests(&format!("/* \" */{deep}"), STEP));
        assert!(nests(&format!("// '\n{deep}"), STEP));
        assert!(nests(&format!("// '\r{deep}"), STEP));
        assert!(!nests(&format!("/* {deep} */"), STEP));
        assert!(!nests(&format!("// {deep}"), STEP));
        assert!(!nests(&format!("/* {deep}"), STEP));
    }

    /// Fable on #1168: a quote in an `allowComments` comment hid the nesting after it.
    #[test]
    fn nests_skips_comments() {
        let deep = "[".repeat(STEP);
        assert!(nests(&format!("/* \" */ {deep}"), STEP));
        assert!(nests(&format!("// \"\n{deep}"), STEP));
        assert!(nests(&format!("// '\r{deep}"), STEP));
        assert!(!nests(&format!("/* {deep} */"), STEP));
        assert!(!nests(&format!("// {deep}"), STEP));
        assert!(
            !nests(&format!("/* {deep}"), STEP),
            "an open comment runs to the end"
        );
        assert!(!nests(&format!("/*/ {deep}"), STEP), "`/*/` is still open");
        assert!(nests(&format!("/**/{deep}"), STEP));
        assert!(
            nests(&format!("[\"/*\", {deep}"), STEP),
            "a `/*` in a string is text"
        );
        assert!(
            nests(&format!("/ {deep}"), STEP),
            "a lone `/` is no comment"
        );
    }

    /// Spark 4.2.0: `from_json('/*/ {"a":1}', 'a int', map('allowComments','true'))` is
    /// `{"a":null}`: the `*` of `/*` does not close the comment. `/**/` does.
    #[test]
    fn the_opening_star_does_not_close_a_comment() {
        let flags = LexerFlags {
            allow_comments: true,
            ..LexerFlags::strict()
        };
        assert_eq!(
            Lexer::new("/*/ 1", flags).skip_trivia(),
            Err(Error::Malformed)
        );
        let mut closed = Lexer::new("/**/ 1", flags);
        assert_eq!(closed.skip_trivia(), Ok(()));
        assert_eq!(closed.rest(), b"1");
        let mut inner = Lexer::new("/*/ */1", flags);
        assert_eq!(inner.skip_trivia(), Ok(()));
        assert_eq!(inner.rest(), b"1");
    }

    /// A batch of shallow rows starts no thread, skips the per-row scan and leaves the thread
    /// unmarked; a walk in it whose nesting the scan missed still moves at its deep level.
    #[test]
    fn a_shallow_batch_starts_no_thread() -> Result<(), String> {
        let json = StringArray::from(vec![Some("[1]"), None, Some("{\"a\":[2]}")]);
        let before = moves();
        let seen = super::per_batch(&json, || {
            let shallow = SHALLOW_BATCH.with(std::cell::Cell::get);
            let row = per_row("[1]", || Ok::<_, Error>(3)).map_err(|_| no_thread())?;
            let deep = on_own_stack(STEP, || {
                Ok::<_, Error>(ON_BIG_STACK.with(std::cell::Cell::get))
            })
            .map_err(|_| no_thread())?;
            Ok((shallow, row, deep))
        })
        .map_err(|e| e.to_string())?;
        assert_eq!(seen, (true, 3, true));
        assert_eq!(moves() - before, 1, "only the missed deep level moved");
        assert!(!SHALLOW_BATCH.with(std::cell::Cell::get));
        Ok(())
    }

    /// A deep batch whose thread cannot start is the query error, and nothing of it runs.
    #[test]
    fn a_deep_batch_without_a_thread_is_an_error() {
        let deep = "[".repeat(STEP);
        let json = StringArray::from(vec![deep.as_str()]);
        FAIL_STARTS.with(|b| b.set(true));
        let ran = std::sync::atomic::AtomicBool::new(false);
        let out = super::per_batch(&json, || {
            ran.store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        });
        FAIL_STARTS.with(|b| b.set(false));
        NO_THREAD.with(|b| b.set(false));
        let e = out.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(e.contains("cannot start a thread"), "{e}");
        assert!(!ran.load(std::sync::atomic::Ordering::Relaxed));
    }

    fn no_thread() -> krishiv_common::error::KrishivError {
        super::no_thread_error()
    }
}
