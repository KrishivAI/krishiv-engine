// SPDX-License-Identifier: Apache-2.0
//! `OPTIONS (...)` and `TBLPROPERTIES (...)` clauses as text pairs.
use std::collections::BTreeMap;

use krishiv_sql::ast::{ExprKind, Literal, TableOption};

/// `OPTIONS (...)` / `TBLPROPERTIES (...)` as text pairs, keys lower-cased
/// for options as Spark does not (kept as written).
pub(super) fn options_of(options: &[TableOption], original: &str) -> BTreeMap<String, String> {
    options
        .iter()
        .map(|o| {
            let key = o
                .key
                .parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            let value = o
                .value
                .as_ref()
                .map(|v| match &v.kind {
                    // The parser's value: its escapes are already resolved.
                    ExprKind::Literal(Literal::String(s)) => s.clone(),
                    ExprKind::Literal(Literal::Boolean(b)) => b.to_string(),
                    _ => literal_text(original.get(v.span.start..v.span.end).unwrap_or_default()),
                })
                .unwrap_or_default();
            (key, value)
        })
        .collect()
}

/// A literal's text without its quotes.
fn literal_text(fragment: &str) -> String {
    let f = fragment.trim();
    for q in ['\'', '"'] {
        if f.len() >= 2 && f.starts_with(q) && f.ends_with(q) {
            return f[1..f.len() - 1].to_owned();
        }
    }
    f.to_owned()
}

#[cfg(test)]
mod tests {
    use krishiv_sql::ast::{AlterTableAction, Statement};

    use super::{literal_text, options_of};

    #[test]
    fn literal_text_strips_one_pair_of_quotes() {
        assert_eq!(literal_text("'a b'"), "a b");
        assert_eq!(literal_text("\"x\""), "x");
        assert_eq!(literal_text(" true "), "true");
        assert_eq!(literal_text("'"), "'");
    }

    #[test]
    fn string_values_have_their_escapes_resolved() {
        let sql = r"ALTER TABLE t SET TBLPROPERTIES ('a' = 'it\'s', 'b' = 'x\ty', 'c' = TRUE, 'd' = 10, 'e' = ' z ')";
        let parsed = krishiv_sql::parse_statement(sql, &krishiv_sql::ParserOptions::default());
        let Statement::AlterTable(alter) = parsed.unwrap() else {
            panic!("not an ALTER TABLE");
        };
        let AlterTableAction::SetTblProperties(options) = &alter.action else {
            panic!("not SET TBLPROPERTIES");
        };
        let got = options_of(options, sql);
        let want = [
            ("a", "it's"),
            ("b", "x\ty"),
            ("c", "true"),
            ("d", "10"),
            ("e", " z "),
        ];
        assert_eq!(got.len(), want.len());
        for (k, v) in want {
            assert_eq!(got[k], v, "{k}");
        }
    }
}
