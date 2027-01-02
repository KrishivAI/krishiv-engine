// SPDX-License-Identifier: Apache-2.0
//! `${name}` substitution in SQL text, before parsing (Spark's `VariableSubstitution`, on by default,
//! `spark.sql.variable.substitute`), as Spark's `ConfigReader` does it (v4.2.0; runs of 3.5.7 to 4.3.0 agree).
//!
//! A reference is Java's `\$\{(?:(\w+?):)?(\S+?)\}`: an optional prefix of ASCII word characters and `:`, then
//! the shortest run of non-whitespace characters up to a `}` (so `${x$y}` names `x$y` and `${${x}}` names
//! `${x`). No prefix, `spark`, `sparkconf`, `hivevar` and `hiveconf` read the configuration by the bare name:
//! the text it was set to, the empty string when it is not set (a registered entry's default is not read;
//! `SET hivevar:x = v` stores `x`). `env` and `system` read the process environment; a missing variable takes
//! the default of the registered entry of that name, else stays as written. Any other prefix stays as written.
//! A value is substituted again; a reference met again inside its own value fails with
//! `KRISHIV_SUBSTITUTION_CIRCULAR_REFERENCE` and Spark's text `requirement failed: Circular reference in <text>:
//! <reference>` (Spark's classless `IllegalArgumentException`; Spark Connect sends it as that exception).
//!
//! In a served session (`krishiv server`) `${env:..}` and `${system:..}` stay as written unless
//! `krishiv.server.sql.substituteEnvironment` is on (a recorded difference from Spark: a client must not read the
//! server's secrets), and so does a setting that `SET` and Connect `Config.get` hide (a secret-like key, or a value
//! holding a credential, `krishiv_common::redact::is_redacted_setting`). In every session, also a library one,
//! `${env:..}` and `${system:..}` of a variable under the prefix of a declared `env` secret scope stay as written:
//! only `secret()` reads it, which asks for `USAGE`.
//!
//! An unset key that the profile's Spark release registers is read as Spark's `getConfString(key, "")` reads it
//! (`conf::substitution_text`): a fallback entry reads its parent, and an entry whose converter refuses the empty
//! text (`spark.sql.ansi.enabled`, `spark.sql.shuffle.partitions`, `spark.sql.session.timeZone`) fails the
//! statement with Spark's `INVALID_CONF_VALUE.*` (Spark 3.5's classless `IllegalArgumentException` is raised with
//! the 4.x class, a known difference). Not yet as Spark: `${system:..}` reads the environment (no JVM).
//!
//! The dollar-quoted body of a `CREATE FUNCTION .. LANGUAGE <not SQL> AS $$..$$` is never substituted: it is
//! program text, and `${name}` is JavaScript's template syntax. Spark has no such statement.

use std::borrow::Cow;

use krishiv_common::error::KrishivError;
use krishiv_sql::lexer::{Sym, TokenKind, is_keyword, tokenize};

impl crate::Session {
    /// `query` as this session's parser reads it: its `${name}` references replaced from the
    /// session's configuration, unless `spark.sql.variable.substitute` is false (Spark's
    /// `SparkSqlParser` substitutes before it parses). For callers that parse SQL text themselves
    /// (the golden harness, the Connect translator); outside semver, like the rest of `unstable-ir`.
    ///
    /// # Errors
    /// `KRISHIV_SUBSTITUTION_CIRCULAR_REFERENCE` for a circular reference (Spark's
    /// `requirement failed: Circular reference in ..`).
    #[cfg(feature = "unstable-ir")]
    pub fn substitute_variables(&self, query: &str) -> Result<String, KrishivError> {
        self.substituted(query).map(Cow::into_owned)
    }

    /// `query` with its `${name}` references replaced, unless `spark.sql.variable.substitute` is false.
    pub(crate) fn substituted<'q>(&self, query: &'q str) -> Result<Cow<'q, str>, KrishivError> {
        let config = self.state.conf.snapshot();
        self.substituted_by(&config, query)
    }

    /// [`Self::substitute_variables`] over the configuration as it is now: the returned function
    /// reads that one snapshot at every call, so a `conf().set` made later changes none of its
    /// answers (a query that substitutes in several steps sees one configuration). A circular
    /// reference is `KRISHIV_SUBSTITUTION_CIRCULAR_REFERENCE`, as in [`Self::substitute_variables`]:
    /// a caller that parses the text itself (a Connect expression string) has no later
    /// substitution to raise it.
    ///
    /// # Errors
    /// The returned function fails with `KRISHIV_SUBSTITUTION_CIRCULAR_REFERENCE` on
    /// a circular reference, `KRISHIV_SUBSTITUTION_LIMIT` when the expansion passes a
    /// limit, and with the error of a configuration lookup (an unset typed Spark entry
    /// is `INVALID_CONF_VALUE`).
    #[cfg(feature = "unstable-ir")]
    pub fn variable_substituter(
        &self,
    ) -> impl Fn(&str) -> Result<String, KrishivError> + Send + Sync + 'static {
        self.snapshot_substituter()
    }

    /// [`Self::variable_substituter`] for the crate's own callers, with no feature gate and the
    /// error kept.
    pub(crate) fn snapshot_substituter(
        &self,
    ) -> impl Fn(&str) -> Result<String, KrishivError> + Send + Sync + 'static {
        let (session, config) = (self.clone(), self.state.conf.snapshot());
        move |query| {
            session
                .substituted_by(&config, query)
                .map(std::borrow::Cow::into_owned)
        }
    }

    /// `query` substituted from `config`, which is a snapshot of this session's configuration.
    fn substituted_by<'q>(
        &self,
        config: &krishiv_common::config::Config,
        query: &'q str,
    ) -> Result<Cow<'q, str>, KrishivError> {
        let profile = self.state.conf.profile();
        let serving = self.serves_others();
        if self.substitutes_with(config) {
            substitute(
                query,
                &Sources {
                    conf: &|k| {
                        let v = crate::conf::substitution_text(config, k, profile)?;
                        Ok(
                            (!serving || !krishiv_common::redact::is_redacted_setting(k, Some(&v)))
                                .then_some(v),
                        )
                    },
                    default: &|k| {
                        // The profile's Spark release default stands first (`spark.sql.ansi.enabled` is
                        // false in 3.5, true in 4.x), as in `ConfigEntry.defaultValueString`; the
                        // registered default answers a key the release does not list.
                        match krishiv_common::config::spark_default(profile.line(), k)
                            .map(|e| e.default)
                        {
                            Some(krishiv_common::config::SparkDefault::Value(v)) => {
                                Some(v.to_owned())
                            }
                            _ => crate::conf::registered_default(k),
                        }
                    },
                    environment: &|name| {
                        // A run leaves such a reference as written, so a check has nothing to note.
                        if self.runtime().secrets.holds_variable(name) {
                            return false;
                        }
                        if let Some(check) = &self.state.check
                            && self.run_reads_environment(config)
                        {
                            check.note_environment();
                        }
                        self.reads_environment(config)
                    },
                },
            )
        } else {
            Ok(Cow::Borrowed(query))
        }
    }

    /// Whether `${...}` in a statement of this session is replaced before the statement is parsed:
    /// `spark.sql.variable.substitute` says so, except in a session that runs built-in functions
    /// only ([`Self::new_built_ins_only_session_as_with_profile`]), which never replaces it.
    #[must_use]
    pub fn substitutes_variables(&self) -> bool {
        self.substitutes_with(&self.state.conf.snapshot())
    }

    fn substitutes_with(&self, config: &krishiv_common::config::Config) -> bool {
        !self.state.mode.builtins_only()
            && crate::conf::get(config, "spark.sql.variable.substitute")
                .is_none_or(|v| !v.trim().eq_ignore_ascii_case("false"))
    }

    /// Whether this session is a served one: its runtime (`DeclMode::Server`) serves callers other
    /// than the process owner, so `${name}` shows no setting `SET` and `Config.get` hide
    /// (`krishiv_common::redact::is_redacted_setting`), whatever `substituteEnvironment` says.
    fn serves_others(&self) -> bool {
        self.runtime().catalogs().mode() == crate::catalog_decl::DeclMode::Server
    }

    /// Whether `${env:..}` and `${system:..}` read the process environment: always outside a served
    /// session; in one only when the operator turned `krishiv.server.sql.substituteEnvironment` on at
    /// startup (a cluster key: no `SET` or session builder changes it). Never in a check session, whose caller
    /// would learn the values: it is told that there was something to read (`CheckNotes`).
    pub(crate) fn reads_environment(&self, config: &krishiv_common::config::Config) -> bool {
        self.state.mode != crate::session::SessionMode::Check && self.run_reads_environment(config)
    }

    /// [`Self::reads_environment`] of the session a check stands for.
    fn run_reads_environment(&self, config: &krishiv_common::config::Config) -> bool {
        !self.serves_others()
            || config
                .get(&krishiv_common::config::SERVER_SQL_SUBSTITUTE_ENVIRONMENT)
                .and_then(krishiv_common::config::ConfigValue::as_bool)
                .unwrap_or(false)
    }
}

/// Where a `${name}` reference's value comes from.
pub(crate) struct Sources<'l> {
    /// A configuration key's value (`conf::substitution_text`: the text it was set to; unset, the empty
    /// string, or Spark's `INVALID_CONF_VALUE` for a typed Spark entry); `None` keeps the reference as written
    /// (a setting a served session hides).
    pub(crate) conf: &'l dyn Fn(&str) -> Result<Option<String>, KrishivError>,
    /// The default of the registered entry named so, for an `${env:..}` or `${system:..}` that finds no
    /// variable (Spark's `ConfigReader.getOrDefault`).
    pub(crate) default: &'l dyn Fn(&str) -> Option<String>,
    /// Whether `${env:..}` and `${system:..}` of this name read the process environment; when not,
    /// they stay as written.
    pub(crate) environment: &'l dyn Fn(&str) -> bool,
}

/// The most nested values a substitution follows (a chain of values that name each other, no key twice).
const MAX_DEPTH: usize = 128;
/// The most references one substitution expands, so a chain whose values name their predecessor twice
/// (`2^n` expansions) ends with an error instead of running for ever.
const MAX_REFERENCES: usize = 10_000;
/// The longest text one substitution produces, in bytes.
const MAX_OUTPUT: usize = 16 << 20;

/// What one substitution has spent of its limits.
struct Spent {
    references: usize,
}

fn limit(what: &str, limit: String) -> KrishivError {
    krishiv_common::error::KrishivSubstitutionLimit {
        what: what.to_owned(),
        limit,
    }
    .into()
}

/// `text` with every `${name}` reference replaced from `sources`.
pub(crate) fn substitute<'a>(
    text: &'a str,
    sources: &Sources<'_>,
) -> Result<Cow<'a, str>, KrishivError> {
    if !text.contains("${") {
        return Ok(Cow::Borrowed(text));
    }
    let (used, spent) = (&mut Vec::new(), &mut Spent { references: 0 });
    let mut out = String::new();
    let mut at = 0;
    for body in foreign_bodies(text) {
        out.push_str(&go(&text[at..body.start], sources, used, spent)?);
        out.push_str(&text[body.clone()]);
        at = body.end;
    }
    out.push_str(&go(&text[at..], sources, used, spent)?);
    // `go` checks each piece; the limit is on the whole text.
    if spent.references > 0 && out.len() > MAX_OUTPUT {
        return Err(limit("length", format!("{MAX_OUTPUT} bytes")));
    }
    Ok(Cow::Owned(out))
}

/// Where the dollar-quoted bodies of functions in a language other than SQL are in `text`: each
/// `AS $tag$..$tag$` with `CREATE` and `LANGUAGE <not SQL>` before it in the same statement.
fn foreign_bodies(text: &str) -> Vec<std::ops::Range<usize>> {
    // Most texts with a `${` have no such function: they are not lexed.
    if !text
        .as_bytes()
        .windows(8)
        .any(|w| w.eq_ignore_ascii_case(b"language"))
    {
        return Vec::new();
    }
    let (mut create, mut foreign, mut after_language, mut after_as) = (false, false, false, false);
    let mut found = Vec::new();
    for token in tokenize(text) {
        let range = token.span.range();
        match token.kind {
            TokenKind::Comment => continue,
            TokenKind::Sym(Sym::Semi) => (create, foreign) = (false, false),
            TokenKind::DollarString if create && foreign && after_as => found.push(range.clone()),
            _ => {}
        }
        let word = match token.kind {
            TokenKind::Word => &text[range],
            _ => "",
        };
        create |= is_keyword(word, "CREATE");
        // The language may be a quoted name.
        let language = match token.kind {
            TokenKind::QuotedIdent | TokenKind::DoubleQuoted | TokenKind::String => {
                text[token.span.range()].trim_matches(['`', '"', '\''])
            }
            _ => word,
        };
        foreign |= after_language && !language.is_empty() && !is_keyword(language, "SQL");
        after_language = is_keyword(word, "LANGUAGE");
        after_as = is_keyword(word, "AS");
    }
    found
}

/// `text` substituted, `used` the references whose values it came from (Spark's `usedRefs`).
fn go(
    text: &str,
    sources: &Sources<'_>,
    used: &mut Vec<String>,
    spent: &mut Spent,
) -> Result<String, KrishivError> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("${") {
        out.push_str(&rest[..at]);
        let Some(found) = reference(&rest[at + 2..]) else {
            // No reference starts at this `$`: the scan goes on from the next character.
            out.push('$');
            rest = &rest[at + 1..];
            continue;
        };
        let end = at + 2 + found.len;
        let key = match found.prefix {
            Some(prefix) => format!("{prefix}:{}", found.name),
            None => found.name.to_owned(),
        };
        if used.contains(&key) {
            return Err(
                krishiv_common::error::KrishivSubstitutionCircularReference {
                    text: text.to_owned(),
                    reference: key,
                }
                .into(),
            );
        }
        match value(found.prefix, found.name, sources)? {
            Some(v) => {
                spent.references += 1;
                if spent.references > MAX_REFERENCES {
                    return Err(limit("number of references", MAX_REFERENCES.to_string()));
                }
                if used.len() >= MAX_DEPTH {
                    return Err(limit("nesting depth", MAX_DEPTH.to_string()));
                }
                used.push(key);
                let replaced = go(&v, sources, used, spent);
                used.pop();
                out.push_str(&replaced?);
            }
            None => out.push_str(&rest[at..end]),
        }
        if out.len() > MAX_OUTPUT {
            return Err(limit("length", format!("{MAX_OUTPUT} bytes")));
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    Ok(out)
}

/// A reference after its `${`.
struct Reference<'t> {
    prefix: Option<&'t str>,
    name: &'t str,
    /// Its length after the `${`, the closing `}` included.
    len: usize,
}

/// The reference that starts right after a `${`, if any: with a prefix when one fits, else without.
fn reference(after: &str) -> Option<Reference<'_>> {
    let word = after
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
        .count();
    if word > 0
        && let Some(tail) = after[word..].strip_prefix(':')
        && let Some(n) = name_len(tail)
    {
        return Some(Reference {
            prefix: Some(&after[..word]),
            name: &tail[..n],
            len: word + 1 + n + 1,
        });
    }
    let n = name_len(after)?;
    Some(Reference {
        prefix: None,
        name: &after[..n],
        len: n + 1,
    })
}

/// The length of the shortest run of at least one non-whitespace character at the start of `text`
/// that a `}` follows (Java's `\S+?\}`).
fn name_len(text: &str) -> Option<usize> {
    let mut chars = text.char_indices();
    let (_, first) = chars.next()?;
    if is_space(first) {
        return None;
    }
    for (i, c) in chars {
        if c == '}' {
            return Some(i);
        }
        if is_space(c) {
            return None;
        }
    }
    None
}

/// Java's `\s`.
fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r')
}

/// The value of a reference, or `None` when it stays as written.
fn value(
    prefix: Option<&str>,
    name: &str,
    sources: &Sources<'_>,
) -> Result<Option<String>, KrishivError> {
    Ok(match prefix {
        None | Some("spark" | "sparkconf" | "hivevar" | "hiveconf") => (sources.conf)(name)?,
        Some("env" | "system") if !(sources.environment)(name) => None,
        Some("env" | "system") => std::env::var(name).ok().or_else(|| (sources.default)(name)),
        Some(_) => None,
    })
}

#[cfg(test)]
mod tests;
