// SPDX-License-Identifier: Apache-2.0
//! Which columns an `ALTER TABLE` in `cdc.ddl_history` drops.
//!
//! Whether a column is still there is known from the server's catalog; the history only says since when it is not. The
//! text of a statement is never shown: a default in it can be the customer's data.

/// The parts of a statement that matter here.
#[derive(Debug, PartialEq, Eq)]
enum Token {
    /// A bare word, in lower case, and as it was written.
    Word(String, String),
    /// A name in brackets or quotes.
    Quoted(String),
    /// Any other sign.
    Sign(char),
}

impl Token {
    fn is(&self, word: &str) -> bool {
        matches!(self, Self::Word(lower, _) if lower == word)
    }

    fn name(&self) -> Option<&str> {
        match self {
            Self::Word(_, name) | Self::Quoted(name) => Some(name),
            Self::Sign(_) => None,
        }
    }
}

/// Reads up to the closing sign, which is written twice inside.
fn until(chars: &mut std::iter::Peekable<std::str::Chars<'_>>, close: char) -> String {
    let mut text = String::new();
    while let Some(c) = chars.next() {
        if c == close {
            if chars.peek() != Some(&close) {
                break;
            }
            chars.next();
        }
        text.push(c);
    }
    text
}

fn tokens(sql: &str) -> Vec<Token> {
    let mut chars = sql.chars().peekable();
    let mut tokens = Vec::new();
    while let Some(c) = chars.next() {
        match c {
            _ if c.is_whitespace() => {}
            '[' => tokens.push(Token::Quoted(until(&mut chars, ']'))),
            '"' => tokens.push(Token::Quoted(until(&mut chars, '"'))),
            '\'' => {
                until(&mut chars, '\'');
                tokens.push(Token::Sign('\''));
            }
            '-' if chars.peek() == Some(&'-') => {
                chars.by_ref().find(|c| *c == '\n');
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                // Comments nest.
                let (mut depth, mut before) = (1_usize, ' ');
                for c in chars.by_ref() {
                    match (before, c) {
                        ('*', '/') => {
                            depth -= 1;
                            before = ' ';
                        }
                        ('/', '*') => {
                            depth += 1;
                            before = ' ';
                        }
                        _ => before = c,
                    }
                    if depth == 0 {
                        break;
                    }
                }
            }
            _ if c.is_alphanumeric() || matches!(c, '_' | '@' | '#' | '$') => {
                let mut word = String::from(c);
                while let Some(c) =
                    chars.next_if(|c| c.is_alphanumeric() || matches!(c, '_' | '@' | '#' | '$'))
                {
                    word.push(c);
                }
                tokens.push(Token::Word(word.to_lowercase(), word));
            }
            _ => tokens.push(Token::Sign(c)),
        }
    }
    tokens
}

/// The columns that a statement drops, in its spelling; empty for any other statement.
pub(super) fn dropped(sql: &str) -> Vec<String> {
    let tokens = tokens(sql);
    let Some(drop) = tokens.iter().position(|t| t.is("drop")) else {
        return Vec::new();
    };
    let mut names = Vec::new();
    let mut columns = false;
    // Each part of the list is a column or a constraint, and goes on being one until the other word.
    for part in tokens
        .get(drop + 1..)
        .unwrap_or_default()
        .split(|t| *t == Token::Sign(','))
    {
        let mut part = part.iter().peekable();
        if part.next_if(|t| t.is("column")).is_some() {
            columns = true;
        } else if part.next_if(|t| t.is("constraint")).is_some() {
            columns = false;
        }
        if part.peek().is_some_and(|t| t.is("if")) {
            part.next();
            part.next_if(|t| t.is("exists"));
        }
        if let Some(name) = part.next().filter(|_| columns).and_then(Token::name) {
            names.push(name.to_owned());
        }
    }
    names
}

#[cfg(test)]
mod tests {
    use super::dropped;

    #[test]
    fn finds_the_columns_of_every_form() {
        assert_eq!(dropped("ALTER TABLE dbo.t DROP COLUMN a"), ["a"]);
        assert_eq!(
            dropped("alter table [dbo].[t] drop column if exists [a]]b], \"c d\", E;"),
            ["a]b", "c d", "E"]
        );
        assert_eq!(
            dropped("ALTER TABLE t DROP CONSTRAINT pk, x, COLUMN a, b"),
            ["a", "b"]
        );
    }

    #[test]
    fn other_statements_drop_none() {
        for sql in [
            "ALTER TABLE t ADD a int DEFAULT 'drop column b'",
            "ALTER TABLE t ALTER COLUMN a bigint",
            "ALTER TABLE t DROP CONSTRAINT a",
            "ALTER TABLE t DROP a",
            "/* DROP /* COLUMN */ x */ ALTER TABLE t ADD a int -- drop column b",
            "",
            "ALTER TABLE t DROP COLUMN",
        ] {
            assert!(dropped(sql).is_empty(), "{sql}");
        }
    }

    #[test]
    fn a_comment_between_the_words_is_passed_over() {
        assert_eq!(
            dropped("ALTER TABLE t DROP /* b, */ COLUMN -- c\n a"),
            ["a"]
        );
    }
}
