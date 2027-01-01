// SPDX-License-Identifier: Apache-2.0
//! The statements an app session may not run ([`app_refusal`]): a session opened by an app for a
//! person reads and changes rows, but creates, changes and drops nothing in the catalog, and changes
//! no shared state.
//!
//! The table is by statement kind, not by [`StatementClass`](crate::StatementClass): `TRUNCATE` and
//! `ANALYZE` are `WRITE` like `INSERT`, and only the kind tells them apart. The match has no wildcard
//! arm, so a new statement does not compile until someone decides whether an app may run it.

use crate::ast::{
    CacheKind, DeltaCommand, ExplainMode, Expr, ExprKind, Literal, SetKind, Statement, TableOption,
};

/// The setting that lets a write add columns to its table; an app session may not turn it on.
pub const AUTO_MERGE_KEY: &str = "spark.databricks.delta.schema.autoMerge.enabled";

/// Whether `name` is a write option that changes the target's schema (`mergeSchema`,
/// `overwriteSchema`, and Iceberg's `merge-schema`), in any letter case.
#[must_use]
pub fn is_schema_change_option(name: &str) -> bool {
    ["mergeSchema", "overwriteSchema", "merge-schema"]
        .iter()
        .any(|n| name.trim().eq_ignore_ascii_case(n))
}

/// Whether setting `key` to `value` turns on what an app session may not have: [`AUTO_MERGE_KEY`]
/// with anything but `false`.
#[must_use]
pub fn is_app_refused_setting(key: &str, value: &str) -> bool {
    key.trim().eq_ignore_ascii_case(AUTO_MERGE_KEY) && !value.trim().eq_ignore_ascii_case("false")
}

/// What an app session may not run in `statement`, as the refusal names it; `None` when it may.
///
/// `EXPLAIN ANALYZE` runs its statement and a script runs every statement in it, so each is refused
/// for what it holds. `EXECUTE IMMEDIATE` is let through: its text is parsed and asked about again
/// when it runs. `DROP VIEW v` is let through too, since only the session knows whether `v` is a
/// temporary view or a stored one.
#[must_use]
#[deny(clippy::wildcard_enum_match_arm)]
pub fn app_refusal(statement: &Statement) -> Option<&'static str> {
    const EVOLUTION: &str = "a write that changes the table's schema";
    match statement {
        Statement::Query(_)
        | Statement::Show(_)
        | Statement::Describe(_)
        | Statement::ListResource(_)
        | Statement::ShowDropped(_)
        | Statement::ShowExtensions(_)
        | Statement::ExecuteImmediate(_)
        | Statement::Reset(_)
        | Statement::Use(_)
        | Statement::DeclareVariable(_)
        | Statement::SetVariable(_)
        | Statement::DropVariable(_)
        | Statement::CreateView(_)
        | Statement::DropView(_) => None,
        Statement::Explain(e) => match e.mode {
            ExplainMode::Analyze => app_refusal(&e.statement),
            ExplainMode::Simple
            | ExplainMode::Extended
            | ExplainMode::Formatted
            | ExplainMode::Codegen
            | ExplainMode::Cost
            | ExplainMode::Verbose
            | ExplainMode::Json
            | ExplainMode::Incremental => None,
        },
        Statement::Script(c) => {
            let mut refused = None;
            crate::classify::script_leaves(c, &mut |s| {
                refused = refused.or_else(|| app_refusal(s));
            });
            refused
        }
        Statement::Set(s) => match &s.kind {
            SetKind::Assign { key, value, .. } if is_app_refused_setting(key, value) => {
                Some("turning on automatic schema changes")
            }
            SetKind::All
            | SetKind::Verbose
            | SetKind::Show { .. }
            | SetKind::Assign { .. }
            | SetKind::TimeZone { .. }
            | SetKind::Path { .. } => None,
        },
        Statement::CreateTable(t) => (!t.temporary).then_some("CREATE TABLE"),
        // A global temporary view is visible to every session.
        Statement::CreatePermanentView(v) => {
            (!v.temporary || v.global).then_some("CREATE VIEW of a stored or global view")
        }
        Statement::CreateFunction(f) => {
            (!f.temporary).then_some("CREATE FUNCTION of a stored function")
        }
        Statement::DropFunction(f) => {
            (!f.temporary).then_some("DROP FUNCTION of a stored function")
        }
        Statement::CreateTableLike(_) => Some("CREATE TABLE LIKE"),
        Statement::CreatePersistedFunction(_) => Some("CREATE FUNCTION of a stored function"),
        Statement::CreatePipelineDataset(_) => Some("CREATE of a pipeline dataset"),
        Statement::CreateFlow(_) => Some("CREATE FLOW"),
        Statement::DropTable(_) => Some("DROP TABLE"),
        Statement::CreateNamespace(_) => Some("CREATE SCHEMA"),
        Statement::DropNamespace(_) => Some("DROP SCHEMA"),
        Statement::DropPermanentView(_) => Some("DROP VIEW of a stored view"),
        Statement::AlterTable(_) => Some("ALTER TABLE"),
        Statement::AlterView(_) => Some("ALTER VIEW"),
        Statement::AlterPipeline(_) => Some("ALTER PIPELINE"),
        // They change no row, but rewrite the table's files for every reader.
        Statement::Optimize(_) => Some("OPTIMIZE"),
        Statement::Reorg(_) => Some("REORG TABLE"),
        Statement::AlterNamespace(_) => Some("ALTER SCHEMA"),
        Statement::Repair(_) => Some("REPAIR TABLE"),
        Statement::Undrop(_) => Some("UNDROP"),
        Statement::CreateMetricView(_) => Some("CREATE VIEW of a metric view"),
        Statement::Insert(i) => i
            .clauses
            .iter()
            .any(|c| c.with_schema_evolution || changes_schema(&c.target_options))
            .then_some(EVOLUTION),
        Statement::Delete(d) => changes_schema(&d.options).then_some(EVOLUTION),
        Statement::Update(u) => changes_schema(&u.options).then_some(EVOLUTION),
        Statement::Merge(m) => changes_schema(&m.options).then_some(EVOLUTION),
        Statement::Truncate(_) => Some("TRUNCATE TABLE"),
        // `VACUUM` deletes files; `DESCRIBE HISTORY` and `DETAIL` only read the log.
        Statement::DeltaCommand(c) => match c {
            DeltaCommand::Vacuum(_) => Some("VACUUM"),
            DeltaCommand::DescribeHistory { .. } | DeltaCommand::DescribeDetail { .. } => None,
        },
        Statement::LoadData(_) => Some("LOAD DATA"),
        // Both add code that every session of the server runs.
        Statement::InstallExtension(_) => Some("INSTALL EXTENSION"),
        Statement::LoadExtension(_) => Some("LOAD EXTENSION"),
        Statement::InsertDirectory(_) => Some("INSERT OVERWRITE DIRECTORY"),
        Statement::Analyze(_) | Statement::AnalyzeTables(_) => Some("ANALYZE TABLE"),
        Statement::Cache(c) => match &c.kind {
            CacheKind::Cache { .. } | CacheKind::Uncache { .. } => None,
            CacheKind::Clear => Some("CLEAR CACHE"),
        },
        Statement::AccessControl(a) => {
            (!a.command.is_read()).then_some("a change of grants, roles or owners")
        }
        Statement::Refresh(_) => Some("REFRESH"),
        Statement::AddResource(_) => Some("ADD JAR, FILE or ARCHIVE"),
        Statement::Call(_) => Some("CALL of a procedure"),
    }
}

/// Whether one of `options` changes the target's schema: it is refused unless its value is plainly
/// `false`, so a value this cannot read is refused too.
fn changes_schema(options: &[TableOption]) -> bool {
    options.iter().any(|o| {
        let name: Vec<&str> = o.key.parts.iter().map(|p| p.value.as_str()).collect();
        is_schema_change_option(&name.join(".")) && !o.value.as_ref().is_some_and(is_false)
    })
}

fn is_false(e: &Expr) -> bool {
    match &e.kind {
        ExprKind::Literal(Literal::Boolean(b)) => !b,
        ExprKind::Literal(Literal::String(s)) => s.trim().eq_ignore_ascii_case("false"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(sql: &str) -> bool {
        let s = crate::parse_statement(sql, &crate::ParserOptions::default())
            .unwrap_or_else(|e| panic!("{sql}: {:?}", e.error));
        app_refusal(&s).is_some()
    }

    #[test]
    fn an_app_reads_changes_rows_and_keeps_its_own_session_state() {
        for sql in [
            "SELECT 1",
            "SHOW TABLES",
            "DESCRIBE TABLE t",
            "EXPLAIN DROP TABLE t",
            "EXPLAIN ANALYZE SELECT 1",
            "INSERT INTO t VALUES (1)",
            "INSERT OVERWRITE t VALUES (1)",
            "DELETE FROM t WHERE a = 1",
            "UPDATE t SET a = 1",
            "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
            "CREATE TEMPORARY VIEW v AS SELECT 1",
            "DROP VIEW v",
            "SET spark.sql.ansi.enabled = false",
            "SET spark.databricks.delta.schema.autoMerge.enabled",
            "SET spark.databricks.delta.schema.autoMerge.enabled = false",
            "RESET",
            "USE s",
            "CACHE TABLE t",
            "UNCACHE TABLE t",
            "SHOW GRANTS",
            "SHOW EXTENSIONS",
            "EXECUTE IMMEDIATE 'DROP TABLE t'",
            "BEGIN SELECT 1; INSERT INTO t VALUES (1); END",
        ] {
            assert!(!refused(sql), "{sql}");
        }
    }

    #[test]
    fn an_app_changes_nothing_in_the_catalog_and_nothing_shared() {
        for sql in [
            "CREATE TABLE t (a INT)",
            "CREATE OR REPLACE TABLE t AS SELECT 1",
            "CREATE TABLE t LIKE s",
            "DROP TABLE t",
            "UNDROP TABLE t",
            "ALTER TABLE t ADD COLUMN b INT",
            "CREATE VIEW v AS SELECT 1",
            "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 1",
            "ALTER VIEW v AS SELECT 2",
            "CREATE SCHEMA s",
            "DROP SCHEMA s",
            "CREATE FUNCTION f(a INT) RETURNS INT RETURN a",
            "DROP FUNCTION f",
            "TRUNCATE TABLE t",
            "ANALYZE TABLE t COMPUTE STATISTICS",
            "ALTER PIPELINE p OWNER TO `a@b.c`",
            "OPTIMIZE t",
            "REORG TABLE t APPLY (PURGE)",
            "MSCK REPAIR TABLE t",
            "REFRESH TABLE t",
            "CLEAR CACHE",
            "INSTALL geo FROM '/x/geo.kext'",
            "LOAD geo",
            "GRANT SELECT ON TABLE t TO USER:`a@b.c`",
            "EXPLAIN ANALYZE DROP TABLE t",
            "BEGIN SELECT 1; IF 1 = 1 THEN DROP TABLE t; END IF; END",
        ] {
            assert!(refused(sql), "{sql}");
        }
    }

    #[test]
    fn an_app_reads_a_delta_log_and_does_not_vacuum() {
        let delta = crate::ParserOptions {
            delta_grammar: true,
            ..crate::ParserOptions::default()
        };
        for (sql, expected) in [
            ("VACUUM t", true),
            ("VACUUM t DRY RUN", true),
            ("DESCRIBE HISTORY t", false),
            ("DESCRIBE DETAIL t", false),
        ] {
            let s = crate::parse_statement(sql, &delta)
                .unwrap_or_else(|e| panic!("{sql}: {:?}", e.error));
            assert_eq!(app_refusal(&s).is_some(), expected, "{sql}");
        }
    }

    #[test]
    fn a_write_that_changes_the_schema_is_refused_in_any_spelling() {
        for sql in [
            "INSERT INTO t WITH ('mergeSchema' = 'true') VALUES (1)",
            "INSERT INTO t WITH ('MERGESCHEMA' = 'TRUE') VALUES (1)",
            "INSERT INTO t WITH ('merge-schema' = true) VALUES (1)",
            "INSERT INTO t WITH ('overwriteSchema' = 'yes') VALUES (1)",
            "SET spark.databricks.delta.schema.autoMerge.enabled = true",
            "SET SPARK.databricks.delta.schema.AUTOMERGE.enabled = TRUE",
        ] {
            assert!(refused(sql), "{sql}");
        }
        assert!(!refused(
            "INSERT INTO t WITH ('mergeSchema' = 'false') VALUES (1)"
        ));
    }

    #[test]
    fn a_setting_that_is_not_plainly_off_is_refused() {
        assert!(is_app_refused_setting(AUTO_MERGE_KEY, " True "));
        assert!(is_app_refused_setting(AUTO_MERGE_KEY, "1"));
        assert!(!is_app_refused_setting(AUTO_MERGE_KEY, "FALSE"));
        assert!(!is_app_refused_setting("spark.sql.ansi.enabled", "true"));
    }
}
