// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE .. CREATE|DROP|OPTIMIZE INDEX` and `SHOW INDEXES` in the form the Lance connector
//! for Spark 0.9.0 accepts (`tests/fixtures/lance-spark-0.9.0/MAINTAIN.json`, case `indexes`).
//! Statements Spark parses are unchanged.
#![expect(clippy::panic, reason = "test code")]

use krishiv_common::error::ErrorClass;
use krishiv_plan::analyzer::Privilege;
use krishiv_sql::ast::{AlterTableAction, CreateIndex, DdlName, Statement};
use krishiv_sql::{
    ParserOptions, StatementClass, TargetObject, classify, parse_statement, statement_targets,
};

fn parse(sql: &str) -> Statement {
    parse_statement(sql, &ParserOptions::default()).unwrap_or_else(|e| panic!("{sql}: {}", e.error))
}

fn action(sql: &str) -> AlterTableAction {
    match parse(sql) {
        Statement::AlterTable(a) => a.action,
        other => panic!("{sql}: {other:?}"),
    }
}

fn create(sql: &str) -> CreateIndex {
    match action(sql) {
        AlterTableAction::CreateIndex(c) => *c,
        other => panic!("{sql}: {other:?}"),
    }
}

#[test]
fn create_index_keeps_the_method_columns_and_options() {
    let c = create("ALTER TABLE c.s.t CREATE INDEX i1 USING btree (id)");
    assert_eq!(
        (c.name.value.as_str(), c.method.value.as_str()),
        ("i1", "btree")
    );
    assert_eq!(c.columns.len(), 1);
    assert!(c.options.is_empty());

    let c = create(
        "alter table t create index `my index` using IVF_PQ (a.vec, b) \
         with (metric = 'cosine', num_partitions = 256, stem = false);",
    );
    assert_eq!(c.name.value, "my index");
    assert_eq!(c.method.value, "IVF_PQ");
    let columns: Vec<Vec<&str>> = c
        .columns
        .iter()
        .map(|n| n.parts.iter().map(|p| p.value.as_str()).collect())
        .collect();
    assert_eq!(columns, [vec!["a", "vec"], vec!["b"]]);
    assert_eq!(c.options.len(), 3);
}

#[test]
fn drop_and_optimize_name_the_index() {
    assert!(matches!(
        action("ALTER TABLE t DROP INDEX i1"),
        AlterTableAction::DropIndex { name, .. } if name.value == "i1"
    ));
    assert!(matches!(
        action("ALTER TABLE t OPTIMIZE INDEX i1"),
        AlterTableAction::OptimizeIndex { name, .. } if name.value == "i1"
    ));
}

#[test]
fn show_indexes_takes_from_and_in() {
    for sql in ["SHOW INDEXES FROM c.s.t", "show indexes in c.s.t;"] {
        let statement = parse(sql);
        let Statement::ShowIndexes(s) = &statement else {
            panic!("{sql}: {statement:?}")
        };
        assert!(matches!(&s.table, DdlName::Parts(n) if n.parts.len() == 3));
        assert_eq!(classify(&statement), StatementClass::Read);
    }
}

/// An index changes no definition: it needs `MODIFY` on the table and nothing on its schema.
#[test]
fn index_statements_need_modify_on_the_table_only() {
    for sql in [
        "ALTER TABLE t CREATE INDEX i USING btree (id)",
        "ALTER TABLE t DROP INDEX i",
        "ALTER TABLE t OPTIMIZE INDEX i",
    ] {
        let statement = parse(sql);
        assert_eq!(classify(&statement), StatementClass::Ddl, "{sql}");
        let targets = statement_targets(&statement);
        assert_eq!(targets.len(), 1, "{sql}");
        assert_eq!(targets[0].privilege, Privilege::Modify, "{sql}");
        assert!(matches!(targets[0].object, TargetObject::Table(_)), "{sql}");
    }
}

#[test]
fn incomplete_statements_are_syntax_errors() {
    for sql in [
        "ALTER TABLE t CREATE INDEX i (id)",
        "ALTER TABLE t CREATE INDEX i USING btree",
        "ALTER TABLE t CREATE INDEX i USING btree ()",
        "ALTER TABLE t CREATE INDEX i USING btree (id) WITH",
        "ALTER TABLE t DROP INDEX",
        "ALTER TABLE t OPTIMIZE INDEX i extra",
        "SHOW INDEXES",
        "SHOW INDEXES FROM",
        "EXPLAIN SHOW INDEXES FROM t",
    ] {
        match parse_statement(sql, &ParserOptions::default()) {
            Ok(s) => panic!("{sql}: {s:?}"),
            Err(e) => assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}"),
        }
    }
}
