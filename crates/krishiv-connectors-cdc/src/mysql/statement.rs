// SPDX-License-Identifier: Apache-2.0
//! What a statement in the binary log does to the rows and columns of tables.
//!
//! A server that logs rows still logs some statements as text. Those that this module knows to change no rows are
//! passed over; the ones that empty, drop or rename a table say which. Everything else counts as a change of data that
//! the log does not show, also when the text merely cannot be read.

use super::event::Query;

/// The `sql_mode` in which double quotes are around names.
const ANSI_QUOTES: u64 = 4;
/// The `sql_mode` in which a backslash in a text is only a backslash.
const NO_BACKSLASH_ESCAPES: u64 = 1 << 20;

/// A table as a statement names it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Name {
    pub(super) database: String,
    pub(super) table: String,
}

/// What a statement did to the rows of a table that the log does not show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Harm {
    Truncated,
    Dropped,
    Renamed,
    /// Partitions were dropped, emptied or exchanged.
    Partitions,
    /// Its file was taken away or put in place.
    Tablespace,
    /// It got a foreign key whose changes the server makes without logging them.
    Cascade,
    /// A column was given or kept a generated value, which the server computes for every row without logging it.
    Generated,
    /// An `ALTER TABLE` of a form this reader does not know.
    Altered,
}

/// What a statement does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Statement {
    Begin,
    Commit,
    Rollback,
    /// Undoes the last part of the transaction, whose rows were logged before it.
    RollbackTo,
    /// Changes no rows of any table.
    Harmless,
    /// Changes rows of these tables without logging them.
    Harms(Vec<Name>, Harm),
    /// Every table of this database is gone.
    DropDatabase(String),
    /// Anything else: it may have changed rows of any table.
    Other,
}

impl Statement {
    /// Reads a statement. `server` is the version of the server that ran it, as 80403 for 8.4.3.
    pub(super) fn read(query: &Query, server: u32) -> Self {
        let (Ok(database), Ok(text)) = (
            std::str::from_utf8(&query.database),
            std::str::from_utf8(&query.text),
        ) else {
            return Self::Other;
        };
        let mut parser = Parser {
            words: Words {
                text,
                mode: query.mode,
                server,
                conditional: false,
            },
            next: None,
            database,
        };
        parser.statement().unwrap_or(Self::Other)
    }
}

/// The number the server gives its version in a conditional comment: 80403 for `8.4.3-log`.
pub(super) fn version_number(version: &str) -> u32 {
    let mut parts = version.split('.').map(|part| {
        let digits = part
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(part.len());
        part.get(..digits)
            .and_then(|digits| digits.parse::<u32>().ok())
            .map_or(0, |number| number.min(99))
    });
    (0..3).fold(0, |number, _| number * 100 + parts.next().unwrap_or(0))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token<'a> {
    /// A keyword, a number or a name without quotes.
    Word(&'a str),
    /// A name in quotes.
    Quoted(String),
    /// A text in quotes. Its value never matters.
    Text,
    Symbol(char),
}

/// The statement cannot be read.
struct Unreadable;

/// Cuts a statement into tokens, without its comments.
struct Words<'a> {
    text: &'a str,
    mode: u64,
    server: u32,
    /// Inside a comment whose text the server runs.
    conditional: bool,
}

impl<'a> Words<'a> {
    fn next(&mut self) -> Result<Option<Token<'a>>, Unreadable> {
        loop {
            self.text = self
                .text
                .trim_start_matches(|c: char| c.is_ascii_whitespace() || c == '\u{b}');
            if self.conditional
                && let Some(rest) = self.text.strip_prefix("*/")
            {
                self.conditional = false;
                self.text = rest;
            } else if let Some(rest) = self.text.strip_prefix("/*!") {
                self.conditional_comment(rest)?;
            } else if let Some(rest) = self.text.strip_prefix("/*") {
                self.text = rest.split_once("*/").ok_or(Unreadable)?.1;
            } else if self.text.starts_with('#') || self.line_comment() {
                self.text = self.text.split_once('\n').map_or("", |(_, rest)| rest);
            } else {
                break;
            }
        }
        let Some(first) = self.text.chars().next() else {
            return if self.conditional {
                Err(Unreadable)
            } else {
                Ok(None)
            };
        };
        Ok(Some(match first {
            '`' => Token::Quoted(self.quoted(first)?),
            '"' if self.mode & ANSI_QUOTES != 0 => Token::Quoted(self.quoted(first)?),
            '\'' | '"' => {
                self.quoted(first)?;
                Token::Text
            }
            c if in_word(c) => {
                let end = self.text.find(|c| !in_word(c)).unwrap_or(self.text.len());
                let (word, rest) = self.text.split_at(end);
                self.text = rest;
                Token::Word(word)
            }
            c => {
                self.text = self.text.get(c.len_utf8()..).unwrap_or_default();
                Token::Symbol(c)
            }
        }))
    }

    /// Two dashes start a comment only before a space or a control character.
    fn line_comment(&self) -> bool {
        self.text.strip_prefix("--").is_some_and(|rest| {
            rest.chars()
                .next()
                .is_none_or(|c| c.is_ascii_whitespace() || c.is_ascii_control())
        })
    }

    /// Goes into a comment for servers from some version on, or past it if this server is older.
    fn conditional_comment(&mut self, rest: &'a str) -> Result<(), Unreadable> {
        if self.conditional {
            return Err(Unreadable);
        }
        let digits = rest.bytes().take(6).take_while(u8::is_ascii_digit).count();
        let digits = if digits < 5 { 0 } else { digits };
        let (version, rest) = rest.split_at(digits);
        if version
            .parse()
            .is_ok_and(|version: u32| version > self.server)
        {
            self.text = rest.split_once("*/").ok_or(Unreadable)?.1;
        } else {
            self.conditional = true;
            self.text = rest;
        }
        Ok(())
    }

    /// The value between quotes. Two quotes inside it are one.
    fn quoted(&mut self, quote: char) -> Result<String, Unreadable> {
        let name = quote == '`' || (quote == '"' && self.mode & ANSI_QUOTES != 0);
        let escapes = !name && self.mode & NO_BACKSLASH_ESCAPES == 0;
        let mut value = String::new();
        let mut chars = self.text.char_indices().skip(1).peekable();
        while let Some((at, c)) = chars.next() {
            if c == '\\' && escapes {
                chars.next();
            } else if c != quote {
                value.push(c);
            } else if chars.next_if(|(_, next)| *next == quote).is_some() {
                value.push(quote);
            } else {
                self.text = self.text.get(at + 1..).unwrap_or_default();
                return Ok(value);
            }
        }
        Err(Unreadable)
    }
}

fn in_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '$' || !c.is_ascii()
}

struct Parser<'a> {
    words: Words<'a>,
    next: Option<Token<'a>>,
    database: &'a str,
}

impl<'a> Parser<'a> {
    fn token(&mut self) -> Result<Option<Token<'a>>, Unreadable> {
        match self.next.take() {
            Some(token) => Ok(Some(token)),
            None => self.words.next(),
        }
    }

    fn peek(&mut self) -> Result<Option<&Token<'a>>, Unreadable> {
        if self.next.is_none() {
            self.next = self.words.next()?;
        }
        Ok(self.next.as_ref())
    }

    /// Takes the next token if it is this keyword.
    fn word(&mut self, word: &str) -> Result<bool, Unreadable> {
        let found =
            matches!(self.peek()?, Some(Token::Word(next)) if next.eq_ignore_ascii_case(word));
        if found {
            self.next = None;
        }
        Ok(found)
    }

    fn symbol(&mut self, symbol: char) -> Result<bool, Unreadable> {
        let found = self.peek()? == Some(&Token::Symbol(symbol));
        if found {
            self.next = None;
        }
        Ok(found)
    }

    /// The next token as a keyword in capitals.
    fn keyword(&mut self) -> Result<String, Unreadable> {
        match self.token()? {
            Some(Token::Word(word)) => Ok(word.to_ascii_uppercase()),
            _ => Err(Unreadable),
        }
    }

    fn identifier(&mut self) -> Result<String, Unreadable> {
        match self.token()? {
            Some(Token::Word(word)) => Ok(word.to_owned()),
            Some(Token::Quoted(name)) => Ok(name),
            _ => Err(Unreadable),
        }
    }

    fn name(&mut self) -> Result<Name, Unreadable> {
        let first = self.identifier()?;
        Ok(if self.symbol('.')? {
            Name {
                database: first,
                table: self.identifier()?,
            }
        } else {
            Name {
                database: self.database.to_owned(),
                table: first,
            }
        })
    }

    fn if_exists(&mut self) -> Result<(), Unreadable> {
        if self.word("IF")? {
            self.word("NOT")?;
            if !self.word("EXISTS")? {
                return Err(Unreadable);
            }
        }
        Ok(())
    }

    /// Nothing may follow but one semicolon.
    fn end(&mut self) -> Result<(), Unreadable> {
        self.symbol(';')?;
        match self.token()? {
            None => Ok(()),
            Some(_) => Err(Unreadable),
        }
    }

    fn statement(&mut self) -> Result<Statement, Unreadable> {
        Ok(match self.keyword()?.as_str() {
            "BEGIN" => Statement::Begin,
            "START" if self.word("TRANSACTION")? => Statement::Begin,
            "COMMIT" => Statement::Commit,
            "ROLLBACK" => {
                self.word("WORK")?;
                if self.word("TO")? {
                    Statement::RollbackTo
                } else {
                    Statement::Rollback
                }
            }
            "XA" => match self.keyword()?.as_str() {
                "START" | "BEGIN" => Statement::Begin,
                "END" | "PREPARE" | "COMMIT" | "ROLLBACK" => Statement::Harmless,
                _ => Statement::Other,
            },
            "SAVEPOINT" | "RELEASE" | "GRANT" | "REVOKE" | "FLUSH" => Statement::Harmless,
            "ANALYZE" | "OPTIMIZE" | "REPAIR" => {
                let _quiet = self.word("NO_WRITE_TO_BINLOG")? || self.word("LOCAL")?;
                if self.word("TABLE")? || self.word("TABLES")? {
                    Statement::Harmless
                } else {
                    Statement::Other
                }
            }
            "SET" => {
                if self.word("PASSWORD")? || (self.word("DEFAULT")? && self.word("ROLE")?) {
                    Statement::Harmless
                } else {
                    Statement::Other
                }
            }
            "TRUNCATE" => {
                self.word("TABLE")?;
                let name = self.name()?;
                self.end()?;
                Statement::Harms(vec![name], Harm::Truncated)
            }
            "RENAME" => self.rename()?,
            "CREATE" => self.create()?,
            "ALTER" => self.alter()?,
            "DROP" => self.drop()?,
            _ => Statement::Other,
        })
    }

    fn rename(&mut self) -> Result<Statement, Unreadable> {
        if self.word("USER")? {
            return Ok(Statement::Harmless);
        }
        if !self.word("TABLE")? && !self.word("TABLES")? {
            return Ok(Statement::Other);
        }
        let mut tables = Vec::new();
        loop {
            tables.push(self.name()?);
            if !self.word("TO")? {
                return Err(Unreadable);
            }
            // The new name counts too: another table may take the place of a watched one.
            tables.push(self.name()?);
            if !self.symbol(',')? {
                break;
            }
        }
        self.end()?;
        Ok(Statement::Harms(tables, Harm::Renamed))
    }

    fn drop(&mut self) -> Result<Statement, Unreadable> {
        Ok(match self.keyword()?.as_str() {
            "TEMPORARY" if self.word("TABLE")? || self.word("TABLES")? => Statement::Harmless,
            "TABLE" | "TABLES" => {
                self.if_exists()?;
                let mut tables = vec![self.name()?];
                while self.symbol(',')? {
                    tables.push(self.name()?);
                }
                let _nothing = self.word("RESTRICT")? || self.word("CASCADE")?;
                self.end()?;
                Statement::Harms(tables, Harm::Dropped)
            }
            "DATABASE" | "SCHEMA" => {
                self.if_exists()?;
                let database = self.identifier()?;
                self.end()?;
                Statement::DropDatabase(database)
            }
            "INDEX" | "USER" | "ROLE" | "EVENT" | "VIEW" | "TRIGGER" | "PROCEDURE" | "FUNCTION"
            | "SERVER" | "TABLESPACE" => Statement::Harmless,
            "UNDO" if self.word("TABLESPACE")? => Statement::Harmless,
            _ => Statement::Other,
        })
    }

    /// The kind of thing a `CREATE` or `ALTER` is about, past who defines it and how it runs.
    fn object(&mut self) -> Result<String, Unreadable> {
        loop {
            match self.keyword()?.as_str() {
                "OR" if self.word("REPLACE")? => {}
                "ALGORITHM" if self.symbol('=')? => {
                    self.keyword()?;
                }
                "DEFINER" if self.symbol('=')? => {
                    if self.text_or_name()? && self.symbol('@')? {
                        self.text_or_name()?;
                    } else if self.symbol('(')? && !self.symbol(')')? {
                        return Err(Unreadable);
                    }
                }
                "SQL" if self.word("SECURITY")? => {
                    self.keyword()?;
                }
                "AGGREGATE" | "UNIQUE" | "FULLTEXT" | "SPATIAL" | "UNDO" => {}
                object => return Ok(object.to_owned()),
            }
        }
    }

    fn text_or_name(&mut self) -> Result<bool, Unreadable> {
        match self.token()? {
            Some(Token::Text | Token::Word(_) | Token::Quoted(_)) => Ok(true),
            _ => Err(Unreadable),
        }
    }

    fn create(&mut self) -> Result<Statement, Unreadable> {
        Ok(match self.object()?.as_str() {
            "TEMPORARY" if self.word("TABLE")? => Statement::Harmless,
            "TABLE" => {
                self.if_exists()?;
                self.name()?;
                self.create_table()?
            }
            "DATABASE" | "SCHEMA" | "INDEX" | "USER" | "ROLE" | "EVENT" | "VIEW" | "TRIGGER"
            | "PROCEDURE" | "FUNCTION" | "SERVER" | "TABLESPACE" => Statement::Harmless,
            _ => Statement::Other,
        })
    }

    /// A new table is empty unless it is made from a query. With rows logged as rows, the query is not in the text.
    fn create_table(&mut self) -> Result<Statement, Unreadable> {
        let mut depth = 0_usize;
        while let Some(token) = self.token()? {
            match token {
                Token::Symbol('(') => depth += 1,
                Token::Symbol(')') => depth = depth.checked_sub(1).ok_or(Unreadable)?,
                Token::Word(word) => {
                    let query = word.eq_ignore_ascii_case("SELECT")
                        || depth == 0
                            && ["TABLE", "VALUES", "WITH"]
                                .iter()
                                .any(|start| word.eq_ignore_ascii_case(start));
                    if query {
                        return Ok(Statement::Other);
                    }
                }
                _ => {}
            }
        }
        Ok(Statement::Harmless)
    }

    fn alter(&mut self) -> Result<Statement, Unreadable> {
        Ok(match self.object()?.as_str() {
            "TABLE" => {
                let name = self.name()?;
                self.alter_table(name)?
            }
            "DATABASE" | "SCHEMA" | "USER" | "EVENT" | "VIEW" | "PROCEDURE" | "FUNCTION"
            | "SERVER" | "TABLESPACE" | "INSTANCE" => Statement::Harmless,
            _ => Statement::Other,
        })
    }

    /// Added, dropped and changed columns are not looked for here: the table's next map tells them. A column that is
    /// redefined as generated is, because its stored values change and its map may not.
    fn alter_table(&mut self, table: Name) -> Result<Statement, Unreadable> {
        let mut tables = vec![table];
        let mut harm = None;
        let mut first = true;
        loop {
            if self.peek()?.is_none() {
                break;
            }
            let redefines = matches!(self.peek()?, Some(Token::Word(word))
                if word.eq_ignore_ascii_case("MODIFY") || word.eq_ignore_ascii_case("CHANGE"));
            if self.word("RENAME")? {
                if !(self.word("COLUMN")? || self.word("INDEX")? || self.word("KEY")?) {
                    let _optional = self.word("TO")? || self.word("AS")? || self.symbol('=')?;
                    tables.push(self.name()?);
                    harm = harm.or(Some(Harm::Renamed));
                }
            } else if self.word("DROP")? || self.word("TRUNCATE")? {
                if self.word("PARTITION")? {
                    harm = Some(Harm::Partitions);
                }
            } else if self.word("EXCHANGE")? {
                harm = Some(Harm::Partitions);
                let named = self.word("PARTITION")? && self.identifier().is_ok();
                if !(named && self.word("WITH")? && self.word("TABLE")?) {
                    return Err(Unreadable);
                }
                tables.push(self.name()?);
            } else if self.word("DISCARD")? || self.word("IMPORT")? {
                harm = Some(Harm::Tablespace);
            } else if first && !self.known_change()? {
                harm = Some(Harm::Altered);
            }
            first = false;
            harm = harm.or(self.clause(redefines)?);
        }
        Ok(match harm {
            Some(harm) => Statement::Harms(tables, harm),
            None => Statement::Harmless,
        })
    }

    /// Whether the change of a table starts with a word that is known to keep every row.
    fn known_change(&mut self) -> Result<bool, Unreadable> {
        const KNOWN: [&str; 47] = [
            "ADD",
            "ALGORITHM",
            "ALTER",
            "ANALYZE",
            "AUTOEXTEND_SIZE",
            "AUTO_INCREMENT",
            "AVG_ROW_LENGTH",
            "CHANGE",
            "CHARACTER",
            "CHARSET",
            "CHECK",
            "CHECKSUM",
            "COALESCE",
            "COLLATE",
            "COMMENT",
            "COMPRESSION",
            "CONNECTION",
            "CONVERT",
            "DEFAULT",
            "DELAY_KEY_WRITE",
            "DISABLE",
            "ENABLE",
            "ENCRYPTION",
            "ENGINE",
            "ENGINE_ATTRIBUTE",
            "FORCE",
            "INSERT_METHOD",
            "KEY_BLOCK_SIZE",
            "LOCK",
            "MAX_ROWS",
            "MIN_ROWS",
            "MODIFY",
            "OPTIMIZE",
            "ORDER",
            "PACK_KEYS",
            "PARTITION",
            "REBUILD",
            "REMOVE",
            "REORGANIZE",
            "REPAIR",
            "ROW_FORMAT",
            "SECONDARY_ENGINE_ATTRIBUTE",
            "STATS_AUTO_RECALC",
            "STATS_PERSISTENT",
            "STATS_SAMPLE_PAGES",
            "TABLESPACE",
            "WITHOUT",
        ];
        Ok(match self.peek()? {
            Some(Token::Word(word)) => KNOWN.iter().any(|known| word.eq_ignore_ascii_case(known)),
            _ => false,
        })
    }

    /// Goes past the next comma outside of brackets, and tells what the clause does to rows by itself: a foreign key
    /// that changes them, or, when the clause `redefines` a column, a generated value.
    fn clause(&mut self, redefines: bool) -> Result<Option<Harm>, Unreadable> {
        let (mut depth, mut key, mut changes) = (0_usize, false, None);
        while let Some(token) = self.token()? {
            match token {
                Token::Symbol(',') if depth == 0 => break,
                Token::Symbol('(') => depth += 1,
                Token::Symbol(')') => depth = depth.checked_sub(1).ok_or(Unreadable)?,
                Token::Word(word) if word.eq_ignore_ascii_case("REFERENCES") => key = true,
                Token::Word(word) if redefines && depth == 0 && word.eq_ignore_ascii_case("AS") => {
                    changes = Some(Harm::Generated);
                }
                Token::Word(word) if key && word.eq_ignore_ascii_case("CASCADE") => {
                    changes = Some(Harm::Cascade);
                }
                Token::Word(word)
                    if key
                        && word.eq_ignore_ascii_case("SET")
                        && (self.word("NULL")? || self.word("DEFAULT")?) =>
                {
                    changes = Some(Harm::Cascade);
                }
                _ => {}
            }
        }
        Ok(changes)
    }
}

#[cfg(test)]
#[path = "statement_tests.rs"]
mod tests;
