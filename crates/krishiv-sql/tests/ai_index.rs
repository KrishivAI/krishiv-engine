// SPDX-License-Identifier: Apache-2.0
//! `CREATE | REFRESH | DROP AI INDEX` and `SHOW AI INDEXES` (ADR 0083; a Krishiv extension: open
//! Spark has no such grammar, so these are Krishiv-authored goldens of the syntax and the
//! classes). Statements Spark parses are unchanged.
#![expect(clippy::panic, reason = "test code")]

use krishiv_common::error::ErrorClass;
use krishiv_sql::ast::{AiIndexColumns, AiIndexCommand, DdlName, Statement};
use krishiv_sql::{ParserOptions, StatementClass, classify, parse_statement};

fn parse(sql: &str) -> Statement {
    parse_statement(sql, &ParserOptions::default()).unwrap_or_else(|e| panic!("{sql}: {}", e.error))
}

/// The command of `sql`, whose class must be `class`.
fn command(sql: &str, class: StatementClass) -> AiIndexCommand {
    let statement = parse(sql);
    assert_eq!(classify(&statement), class, "{sql}");
    match statement {
        Statement::AiIndex(a) => a.command,
        other => panic!("{sql}: {other:?}"),
    }
}

fn parts(name: &DdlName) -> Vec<&str> {
    match name {
        DdlName::Parts(n) => n.parts.iter().map(|p| p.value.as_str()).collect(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn create_with_every_clause() {
    let AiIndexCommand::Create {
        name,
        table,
        columns,
        key,
        model,
        options,
        if_not_exists,
    } = command(
        "create ai index if not exists `my i` on c.s.t (v, w) key (id, `day`) \
         using model 'm' options (metric 'l2', index_type = 'none');",
        StatementClass::Ddl,
    )
    else {
        panic!("not a CREATE")
    };
    assert_eq!(name, "my i");
    assert_eq!(parts(&table), ["c", "s", "t"]);
    assert_eq!(
        columns,
        AiIndexColumns::Named(vec!["v".to_owned(), "w".to_owned()])
    );
    assert_eq!(key, ["id", "day"]);
    assert_eq!(model.as_deref(), Some("m"));
    let keys: Vec<String> = options
        .iter()
        .map(|o| {
            let parts: Vec<&str> = o.key.parts.iter().map(|p| p.value.as_str()).collect();
            parts.join(".")
        })
        .collect();
    assert_eq!(keys, ["metric", "index_type"]);
    assert!(if_not_exists);
}

#[test]
fn create_with_the_least() {
    let AiIndexCommand::Create {
        columns,
        key,
        model,
        options,
        if_not_exists,
        ..
    } = command("CREATE AI INDEX i ON t (v)", StatementClass::Ddl)
    else {
        panic!("not a CREATE")
    };
    assert_eq!(columns, AiIndexColumns::Named(vec!["v".to_owned()]));
    assert!(key.is_empty() && model.is_none() && options.is_empty() && !if_not_exists);

    let AiIndexCommand::Create { columns, .. } =
        command("CREATE AI INDEX i ON t AUTO COLUMNS", StatementClass::Ddl)
    else {
        panic!("not a CREATE")
    };
    assert_eq!(columns, AiIndexColumns::Auto);
}

#[test]
fn refresh_drop_and_show() {
    let AiIndexCommand::Refresh { name, table } =
        command("REFRESH AI INDEX i ON s.t", StatementClass::Ddl)
    else {
        panic!("not a REFRESH")
    };
    assert_eq!((name.as_str(), parts(&table)), ("i", vec!["s", "t"]));

    for (sql, expect) in [
        ("DROP AI INDEX i ON t", false),
        ("DROP AI INDEX IF EXISTS i ON t", true),
    ] {
        let AiIndexCommand::Drop {
            name, if_exists, ..
        } = command(sql, StatementClass::Ddl)
        else {
            panic!("{sql}")
        };
        assert_eq!((name.as_str(), if_exists), ("i", expect), "{sql}");
    }

    for (sql, expect) in [
        ("SHOW AI INDEXES", None),
        ("SHOW AI INDEXES ON s.t", Some(vec!["s", "t"])),
        ("SHOW AI INDEXES IN t", Some(vec!["t"])),
        ("SHOW AI INDEXES FROM t", Some(vec!["t"])),
    ] {
        let AiIndexCommand::Show { table } = command(sql, StatementClass::Read) else {
            panic!("{sql}")
        };
        assert_eq!(table.as_ref().map(parts), expect, "{sql}");
    }
}

#[test]
fn malformed_forms_are_syntax_errors() {
    for sql in [
        "CREATE AI INDEX ON t (v)",
        "CREATE AI INDEX i (v)",
        "CREATE AI INDEX i ON t",
        "CREATE AI INDEX i ON t ()",
        "CREATE AI INDEX i ON t AUTO",
        "CREATE AI INDEX i ON t (v) KEY",
        "CREATE AI INDEX i ON t (v) USING MODEL m",
        "CREATE AI INDEX i ON t (v) OPTIONS",
        "CREATE OR REPLACE AI INDEX i ON t (v)",
        "DROP AI INDEX i",
        "SHOW AI INDEXES ON",
        "SHOW AI INDEXES t",
        "EXPLAIN CREATE AI INDEX i ON t (v)",
    ] {
        let e = parse_statement(sql, &ParserOptions::default())
            .map(|s| panic!("{sql} parsed: {s:?}"))
            .unwrap_err();
        assert_eq!(
            e.error.error_class(),
            ErrorClass::ParseSyntaxError,
            "{sql}: {}",
            e.error
        );
    }
}

#[test]
fn spark_statements_are_unchanged() {
    // The words stay names.
    for sql in ["SELECT 1 AS ai, 2 AS index", "SELECT indexes FROM ai"] {
        let s = parse(sql);
        assert!(matches!(s, Statement::Query(_)), "{sql}: {s:?}");
    }
    // `REFRESH <path>` takes any text.
    for sql in ["REFRESH ai", "REFRESH ai index", "REFRESH TABLE ai"] {
        let s = parse(sql);
        assert!(!matches!(s, Statement::AiIndex(_)), "{sql}: {s:?}");
    }
}
