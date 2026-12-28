// SPDX-License-Identifier: Apache-2.0
//! `CHECK`, `PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` constraints, as Spark's parser checks them:
//! a `CHECK` is always enforced, a key never is, and a table has at most one primary key.

use krishiv_common::error::{MultiplePrimaryKeys, UnsupportedConstraintCharacteristic};

use super::*;
use crate::ast::{ColumnConstraint, ConstraintCharacteristic, Ident, TableConstraint};

impl Checker<'_> {
    /// Checks a constraint among the elements of a table, or of `ALTER TABLE .. ADD`.
    pub(super) fn table_constraint(&self, c: &TableConstraint) -> R {
        let constraint_type = match &c.kind {
            TableConstraintKind::Check(e) => {
                self.expr(e)?;
                "CHECK"
            }
            TableConstraintKind::PrimaryKey(_) => "PRIMARY KEY",
            TableConstraintKind::Unique(_) => "UNIQUE",
            TableConstraintKind::ForeignKey(..) => "FOREIGN KEY",
        };
        characteristics(constraint_type, &c.characteristics, c.span)
    }

    /// Checks a constraint written after a column's type.
    pub(super) fn column_constraint(&self, c: &ColumnConstraint) -> R {
        let constraint_type = match &c.kind {
            ColumnConstraintKind::Check(e) => {
                self.expr(e)?;
                "CHECK"
            }
            ColumnConstraintKind::PrimaryKey => "PRIMARY KEY",
            ColumnConstraintKind::Unique => "UNIQUE",
            ColumnConstraintKind::References(..) => "FOREIGN KEY",
        };
        characteristics(constraint_type, &c.characteristics, c.span)
    }

    /// Refuses a second primary key, of a column or of the table.
    pub(super) fn one_primary_key(t: &CreateTable) -> R {
        let mut keys = Vec::new();
        for element in &t.elements {
            match element {
                TableElement::Column(c) => {
                    let ColumnName::Ident(name) = &c.name else {
                        continue;
                    };
                    let primary =
                        |k: &&ColumnConstraint| matches!(k.kind, ColumnConstraintKind::PrimaryKey);
                    let count = c.constraints.iter().filter(primary).count();
                    keys.extend((0..count).map(|_| key(std::slice::from_ref(name))));
                }
                TableElement::Constraint(c) => {
                    if let TableConstraintKind::PrimaryKey(columns) = &c.kind {
                        keys.push(key(columns));
                    }
                }
            }
        }
        if keys.len() > 1 {
            let columns = keys.join(", ");
            return Err(at(MultiplePrimaryKeys { columns }, t.span));
        }
        Ok(())
    }
}

/// Why a `CREATE TABLE .. AS SELECT` cannot have these elements.
pub(super) fn ctas_elements(elements: &[TableElement]) -> &'static str {
    let constraint = |e: &TableElement| matches!(e, TableElement::Constraint(_));
    if elements.iter().all(constraint) {
        "Constraints may not be specified in a Create Table As Select (CTAS) statement"
    } else {
        "Schema may not be specified in a Create Table As Select (CTAS) statement"
    }
}

/// A key's columns as Spark lists them: `(a, b)`.
fn key(columns: &[Ident]) -> String {
    let names: Vec<&str> = columns.iter().map(|c| c.value.as_str()).collect();
    format!("({})", names.join(", "))
}

/// Refuses `NOT ENFORCED` on a `CHECK` and `ENFORCED` on a key.
fn characteristics(constraint_type: &str, all: &[ConstraintCharacteristic], span: Span) -> R {
    let check = constraint_type == "CHECK";
    for c in all {
        if let ConstraintCharacteristic::Enforced(enforced) = c
            && *enforced != check
        {
            let characteristic = if *enforced {
                "ENFORCED"
            } else {
                "NOT ENFORCED"
            };
            return Err(at(
                UnsupportedConstraintCharacteristic {
                    characteristic: characteristic.to_owned(),
                    constraint_type: constraint_type.to_owned(),
                },
                span,
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::KrishivError;

    use crate::{ParserOptions, parse_statement};

    fn class(sql: &str, table_constraints: bool) -> Option<String> {
        let opts = ParserOptions {
            table_constraints,
            ..ParserOptions::default()
        };
        let error: KrishivError = parse_statement(sql, &opts).err()?.error;
        Some(error.error_class().name().to_owned())
    }

    #[test]
    fn a_check_is_enforced_and_a_key_is_not() {
        for (sql, refused) in [
            ("ALTER TABLE t ADD CHECK (a > 0) ENFORCED", false),
            ("ALTER TABLE t ADD CHECK (a > 0) NOT ENFORCED", true),
            ("ALTER TABLE t ADD PRIMARY KEY (a) NOT ENFORCED RELY", false),
            ("CREATE TABLE t (a INT UNIQUE ENFORCED)", true),
            ("CREATE TABLE t (a INT REFERENCES o(a) ENFORCED)", true),
        ] {
            let expected = refused.then(|| "UNSUPPORTED_CONSTRAINT_CHARACTERISTIC".to_owned());
            assert_eq!(class(sql, true), expected, "{sql}");
        }
    }

    #[test]
    fn a_table_has_one_primary_key() {
        let two = "CREATE TABLE t (a INT PRIMARY KEY, b INT PRIMARY KEY)";
        assert_eq!(class(two, true).as_deref(), Some("MULTIPLE_PRIMARY_KEYS"));
        assert_eq!(class("CREATE TABLE t (a INT, PRIMARY KEY (a))", true), None);
    }

    #[test]
    fn the_grammar_before_spark_4_1_has_no_constraints() {
        for sql in [
            "CREATE TABLE t (a INT, CHECK (a > 0))",
            "CREATE TABLE t (a INT PRIMARY KEY)",
            "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0)",
            "ALTER TABLE t DROP CONSTRAINT c",
            "ALTER TABLE t DROP CONSTRAINT IF EXISTS c CASCADE",
            "ALTER TABLE t DROP CONSTRAINT c RESTRICT",
        ] {
            assert_eq!(class(sql, true), None, "{sql}");
            assert_eq!(
                class(sql, false).as_deref(),
                Some("PARSE_SYNTAX_ERROR"),
                "{sql}"
            );
        }
    }
}
