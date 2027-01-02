// SPDX-License-Identifier: Apache-2.0
//! `INSTALL`, `LOAD` and `SHOW EXTENSIONS` (ADR 0064; a Krishiv extension: open Spark has no such grammar, so these are
//! Krishiv-authored goldens of the syntax and the classes). Statements Spark parses are unchanged.
#![expect(clippy::panic, reason = "test code")]

use krishiv_common::error::ErrorClass;
use krishiv_sql::ast::{ExtensionSource, LoadTarget, ScriptStatement, Statement};
use krishiv_sql::{ParserOptions, StatementClass, classify, parse_statement};

fn parse(sql: &str) -> Statement {
    parse_statement(sql, &ParserOptions::default()).unwrap_or_else(|e| panic!("{sql}: {}", e.error))
}

#[test]
fn install_names_the_extension_its_source_and_its_version() {
    let file = || Some(ExtensionSource::Location("/x/geo.kext".into()));
    for (sql, source, version, force) in [
        ("INSTALL geo", None, None, false),
        (
            "install geo from core;",
            Some(ExtensionSource::Core),
            None,
            false,
        ),
        (
            "INSTALL geo FROM COMMUNITY VERSION '1.2.0'",
            Some(ExtensionSource::Community),
            Some("1.2.0"),
            false,
        ),
        ("INSTALL geo FROM '/x/geo.kext'", file(), None, false),
        (
            "FORCE INSTALL geo FROM '/x/geo.kext' VERSION '1.2.0'",
            file(),
            Some("1.2.0"),
            true,
        ),
        ("INSTALL geo VERSION '2.0.0'", None, Some("2.0.0"), false),
    ] {
        let statement = parse(sql);
        assert_eq!(classify(&statement), StatementClass::Admin, "{sql}");
        let Statement::InstallExtension(i) = statement else {
            panic!("{sql}: {statement:?}")
        };
        assert_eq!(i.name, "geo", "{sql}");
        assert_eq!(i.source, source, "{sql}");
        assert_eq!(i.version.as_deref(), version, "{sql}");
        assert_eq!(i.force, force, "{sql}");
    }
}

#[test]
fn load_names_an_installed_extension_or_a_file() {
    let name = |n: &str| LoadTarget::Name(n.into());
    for (sql, target) in [
        ("LOAD geo", name("geo")),
        ("load extension geo;", name("geo")),
        ("LOAD EXTENSION data", name("data")),
        ("LOAD '/x/geo.kext'", LoadTarget::Path("/x/geo.kext".into())),
        (
            "LOAD EXTENSION '/x/geo.kext'",
            LoadTarget::Path("/x/geo.kext".into()),
        ),
    ] {
        let statement = parse(sql);
        assert_eq!(classify(&statement), StatementClass::Admin, "{sql}");
        let Statement::LoadExtension(l) = statement else {
            panic!("{sql}: {statement:?}")
        };
        assert_eq!(l.target, target, "{sql}");
    }
    assert!(matches!(
        parse("LOAD DATA INPATH '/x' INTO TABLE t"),
        Statement::LoadData(_)
    ));
}

#[test]
fn show_extensions_only_reads() {
    for sql in ["SHOW EXTENSIONS", "show extensions;"] {
        let statement = parse(sql);
        assert!(matches!(statement, Statement::ShowExtensions(_)), "{sql}");
        assert_eq!(classify(&statement), StatementClass::Read, "{sql}");
    }
}

#[test]
fn incomplete_statements_and_explain_are_syntax_errors() {
    for sql in [
        "INSTALL",
        "FORCE geo",
        "INSTALL geo FROM",
        "INSTALL geo FROM elsewhere",
        "INSTALL geo VERSION 1",
        "INSTALL geo VERSION '1' FROM core",
        "INSTALL geo, h3",
        "LOAD",
        "LOAD;",
        "LOAD EXTENSION",
        "LOAD DATA",
        "LOAD geo VERSION '1.2.0'",
        "LOAD geo, h3",
        "EXPLAIN LOAD geo",
        "SHOW EXTENSIONS LIKE 'g'",
        "EXPLAIN INSTALL geo",
    ] {
        let e = parse_statement(sql, &ParserOptions::default()).expect_err(sql);
        assert_eq!(e.error.error_class(), ErrorClass::ParseSyntaxError, "{sql}");
        assert_eq!(e.error.sql_state(), Some("42601"), "{sql}");
    }
}

#[test]
fn the_words_stay_usable_as_names() {
    for sql in [
        "SELECT install, force, extensions, core, community FROM install",
        "SELECT 1 AS install",
        "SELECT load, extension FROM load",
        "CREATE TABLE extensions (force INT)",
        "SHOW TABLES IN extensions",
    ] {
        let statement = parse(sql);
        assert!(
            !matches!(
                statement,
                Statement::InstallExtension(_)
                    | Statement::LoadExtension(_)
                    | Statement::ShowExtensions(_)
            ),
            "{sql}"
        );
    }
    for label in ["load", "install"] {
        let sql = format!("BEGIN {label}: BEGIN SELECT 1; END {label}; END");
        let Statement::Script(script) = parse(&sql) else {
            panic!("{sql}")
        };
        let [ScriptStatement::Compound(inner)] = script.body.as_slice() else {
            panic!("{sql}: {:?}", script.body)
        };
        assert_eq!(inner.label.as_ref().map(|l| l.value.as_str()), Some(label));
        let [ScriptStatement::Sql(body)] = inner.body.as_slice() else {
            panic!("{sql}: {:?}", inner.body)
        };
        assert!(matches!(**body, Statement::Query(_)), "{sql}: {body:?}");
    }
}
