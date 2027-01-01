// SPDX-License-Identifier: Apache-2.0
//! From a function body to a JavaScript function expression.

use krishiv_common::error::KrishivError;

use crate::unsupported;

/// A language that this crate runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Language {
    /// Plain JavaScript (ES2023), run as written.
    JavaScript,
    /// TypeScript: the types are removed, not checked.
    TypeScript,
}

impl Language {
    /// The language of a `LANGUAGE` clause, in any case; `None` for another language.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        [Self::JavaScript, Self::TypeScript]
            .into_iter()
            .find(|l| l.name().eq_ignore_ascii_case(name))
    }

    /// The name in SQL.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::JavaScript => "JAVASCRIPT",
            Self::TypeScript => "TYPESCRIPT",
        }
    }
}

/// Words that cannot name a parameter in strict-mode JavaScript, or in TypeScript.
const RESERVED: &[&str] = &[
    "arguments",
    "await",
    "break",
    "case",
    "catch",
    "class",
    "const",
    "continue",
    "debugger",
    "default",
    "delete",
    "do",
    "else",
    "enum",
    "eval",
    "export",
    "extends",
    "false",
    "finally",
    "for",
    "function",
    "if",
    "implements",
    "import",
    "in",
    "instanceof",
    "interface",
    "let",
    "new",
    "null",
    "package",
    "private",
    "protected",
    "public",
    "return",
    "static",
    "super",
    "switch",
    "this",
    "throw",
    "true",
    "try",
    "typeof",
    "var",
    "void",
    "while",
    "with",
    "yield",
];

/// The function expression for `body`, with the SQL parameters in scope under their names.
///
/// The body keeps its lines and columns: it starts on the second line, and one line follows it. The guests count on
/// that when they report where an error is.
///
/// A body that closes the function early only changes what runs inside the sandbox.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a parameter whose name is not a JavaScript name.
pub fn wrap(parameters: &[&str], body: &str) -> Result<String, KrishivError> {
    for name in parameters {
        if !is_name(name) {
            return Err(unsupported(format!(
                "the parameter name `{name}` in a JavaScript function: it is not a JavaScript variable name; rename the \
                 parameter"
            )));
        }
    }
    let parameters = parameters.join(",");
    Ok(format!(
        "(function({parameters}){{\"use strict\";\n{body}\n}})"
    ))
}

/// Stricter than JavaScript for letters outside ASCII, so that no accepted name can be anything but a name.
fn is_name(name: &str) -> bool {
    let mut chars = name.chars();
    let mark = |c: char| c == '_' || c == '$';
    chars.next().is_some_and(|c| c.is_alphabetic() || mark(c))
        && chars.all(|c| c.is_alphanumeric() || mark(c))
        && RESERVED.binary_search(&name).is_err()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_language_is_found_in_any_case() {
        assert_eq!(
            Language::from_name("JavaScript"),
            Some(Language::JavaScript)
        );
        assert_eq!(
            Language::from_name("typescript"),
            Some(Language::TypeScript)
        );
        assert_eq!(Language::from_name("PYTHON"), None);
    }

    #[test]
    fn the_body_starts_on_line_two_and_ends_before_the_last_line() {
        assert_eq!(
            wrap(&["a", "b"], "return a\n  + b // sum").unwrap(),
            "(function(a,b){\"use strict\";\nreturn a\n  + b // sum\n})"
        );
        assert_eq!(
            wrap(&[], "return 1").unwrap(),
            "(function(){\"use strict\";\nreturn 1\n})"
        );
    }

    #[test]
    fn a_parameter_must_be_a_javascript_name() {
        for name in ["a", "_x1", "$", "größe", "of"] {
            assert!(wrap(&[name], "").is_ok(), "{name}");
        }
        for name in ["", "1a", "a b", "a-b", "a){", "a=1", "class", "eval", "a\n"] {
            let e = wrap(&["ok", name], "").unwrap_err();
            assert!(e.message().contains(&format!("`{name}`")), "{e}");
        }
    }

    #[test]
    fn the_reserved_words_are_sorted() {
        assert!(RESERVED.is_sorted());
    }
}
