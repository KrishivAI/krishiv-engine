// SPDX-License-Identifier: Apache-2.0
//! Tests of what a statement in the log does to the watched tables.

use super::*;

fn read_with(text: &str, mode: u64) -> Statement {
    let query = Query {
        database: "shop".into(),
        text: text.as_bytes().to_vec().into(),
        mode,
    };
    Statement::read(&query, 80403)
}

fn read(text: &str) -> Statement {
    read_with(text, 0)
}

/// `Harms` over tables given as `database.table`.
fn harms(tables: &[&str], harm: Harm) -> Statement {
    let tables = tables.iter().map(|name| {
        let (database, table) = name.split_once('.').expect("a database");
        Name {
            database: database.into(),
            table: table.into(),
        }
    });
    Statement::Harms(tables.collect(), harm)
}

#[test]
fn versions_are_numbers() {
    for (version, number) in [
        ("8.4.3", 80403),
        ("8.0.36-28.1", 80036),
        ("9.1.0-log", 90100),
        ("x", 0),
    ] {
        assert_eq!(version_number(version), number, "{version}");
    }
}

#[test]
fn transactions() {
    for (text, kind) in [
        ("BEGIN", Statement::Begin),
        ("start transaction", Statement::Begin),
        ("XA START X'31',X'',1", Statement::Begin),
        ("XA END X'31',X'',1", Statement::Harmless),
        ("XA COMMIT X'31',X'',1", Statement::Harmless),
        ("COMMIT", Statement::Commit),
        ("ROLLBACK", Statement::Rollback),
        ("SAVEPOINT `a`", Statement::Harmless),
        ("ROLLBACK TO `a`", Statement::RollbackTo),
        ("rollback work to savepoint a", Statement::RollbackTo),
    ] {
        assert_eq!(read(text), kind, "{text}");
    }
}

#[test]
fn statements_that_change_no_rows() {
    for text in [
        "CREATE USER 'a'@'%' IDENTIFIED WITH 'caching_sha2_password' AS 'x'",
        "ALTER USER a",
        "DROP USER a",
        "RENAME USER a TO b",
        "SET PASSWORD FOR a = 'x'",
        "CREATE ROLE r",
        "DROP ROLE r",
        "GRANT SELECT ON *.* TO a",
        "REVOKE SELECT ON *.* FROM a",
        "FLUSH PRIVILEGES",
        "ANALYZE TABLE t",
        "ANALYZE LOCAL TABLE t",
        "OPTIMIZE TABLE t",
        "REPAIR TABLE t",
        "CREATE DATABASE d",
        "ALTER DATABASE d CHARACTER SET utf8mb4",
        "CREATE DEFINER=`a`@`%` EVENT e ON SCHEDULE EVERY 1 DAY DO DELETE FROM t",
        "ALTER DEFINER=CURRENT_USER() EVENT e DISABLE",
        "DROP EVENT e",
        "CREATE INDEX i ON t (a)",
        "CREATE UNIQUE INDEX i ON t (a)",
        "DROP INDEX i ON t",
        "CREATE OR REPLACE ALGORITHM=UNDEFINED DEFINER=`a`@`%` SQL SECURITY DEFINER VIEW v AS SELECT 1",
        "DROP VIEW v",
        "CREATE DEFINER=`a`@`%` TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1",
        "DROP TRIGGER g",
        "CREATE DEFINER=`a`@`%` PROCEDURE p() TRUNCATE t",
        "CREATE AGGREGATE FUNCTION f RETURNS INT SONAME 'x'",
        "DROP PROCEDURE p",
        "DROP FUNCTION f",
        "CREATE TABLE t (a INT, b TEXT DEFAULT ('x'))",
        "CREATE TABLE `t` (`a` int) START TRANSACTION",
        "CREATE TABLE IF NOT EXISTS t LIKE d.s",
        "CREATE TABLE t (a INT) /*!50100 PARTITION BY RANGE (a) (PARTITION p VALUES LESS THAN (3)) */",
        "CREATE TEMPORARY TABLE t AS SELECT 1",
        "DROP /*!40005 TEMPORARY */ TABLE IF EXISTS `t`",
    ] {
        assert_eq!(read(text), Statement::Harmless, "{text}");
    }
}

#[test]
fn changes_of_data_and_whatever_is_not_known() {
    for text in [
        "",
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET a = 1",
        "DELETE FROM t",
        "REPLACE INTO t VALUES (1)",
        "WITH x AS (SELECT 1) DELETE FROM t",
        "CALL p()",
        "CREATE TABLE t AS SELECT 1",
        "CREATE TABLE t (a INT) SELECT 1 a",
        "CREATE TABLE t (SELECT 1 a)",
        "CREATE TABLE t TABLE s",
        "CREATE TABLE t AS VALUES ROW(1)",
        "CREATE TABLE t AS WITH x AS (TABLE s) TABLE x",
        "CREATE SOMETHING x",
        "DROP TABLE",
        "DROP TABLE t extra",
        "DROP TABLE `t",
        "RENAME TABLE a",
        "TRUNCATE t; DELETE FROM u",
        "ANALYZE UPDATE t SET a = 1",
        "SET GLOBAL x = 1",
        "/* no end",
        "/*!50000 BEGIN",
    ] {
        let kind = read(text);
        // The begin of an unfinished comment is enough to know the statement.
        if text == "/*!50000 BEGIN" {
            assert_eq!(kind, Statement::Begin);
        } else {
            assert_eq!(kind, Statement::Other, "{text}");
        }
    }
    let query = Query {
        database: "shop".into(),
        text: b"DROP TABLE `\xe9`"[..].into(),
        mode: 0,
    };
    assert_eq!(Statement::read(&query, 80403), Statement::Other);
}

#[test]
fn tables_that_are_emptied_dropped_or_renamed() {
    for (text, tables, harm) in [
        ("TRUNCATE t", &["shop.t"][..], Harm::Truncated),
        (
            "truncate table `a``b`.`c d`;",
            &["a`b.c d"],
            Harm::Truncated,
        ),
        ("DROP TABLE t", &["shop.t"], Harm::Dropped),
        (
            "DROP TABLE IF EXISTS `t` , d . u CASCADE /* generated by server */",
            &["shop.t", "d.u"],
            Harm::Dropped,
        ),
        (
            "RENAME TABLE a TO b, d.c TO e.f",
            &["shop.a", "shop.b", "d.c", "e.f"],
            Harm::Renamed,
        ),
        (
            "ALTER TABLE a RENAME b",
            &["shop.a", "shop.b"],
            Harm::Renamed,
        ),
        (
            "ALTER TABLE a ADD x INT, RENAME TO d.b",
            &["shop.a", "d.b"],
            Harm::Renamed,
        ),
        (
            "ALTER TABLE a DROP PARTITION p, q",
            &["shop.a"],
            Harm::Partitions,
        ),
        (
            "ALTER TABLE a TRUNCATE PARTITION ALL",
            &["shop.a"],
            Harm::Partitions,
        ),
        (
            "ALTER TABLE a ALGORITHM=INPLACE, DROP PARTITION p",
            &["shop.a"],
            Harm::Partitions,
        ),
        (
            "ALTER TABLE a EXCHANGE PARTITION p WITH TABLE d.b",
            &["shop.a", "d.b"],
            Harm::Partitions,
        ),
        (
            "ALTER TABLE a IMPORT TABLESPACE",
            &["shop.a"],
            Harm::Tablespace,
        ),
        ("ALTER TABLE a FROBNICATE", &["shop.a"], Harm::Altered),
        (
            "ALTER TABLE a ADD FOREIGN KEY (x) REFERENCES b (y) ON DELETE CASCADE",
            &["shop.a"],
            Harm::Cascade,
        ),
        (
            "ALTER TABLE a ADD CONSTRAINT k FOREIGN KEY (x) REFERENCES b (y) ON UPDATE SET NULL",
            &["shop.a"],
            Harm::Cascade,
        ),
    ] {
        assert_eq!(read(text), harms(tables, harm), "{text}");
    }
    assert_eq!(
        read("DROP SCHEMA IF EXISTS `d`"),
        Statement::DropDatabase("d".into())
    );
}

#[test]
fn a_column_redefined_as_generated_changes_rows() {
    for text in [
        "ALTER TABLE a MODIFY COLUMN g INT GENERATED ALWAYS AS (id + 2) STORED",
        "ALTER TABLE a MODIFY g INT AS (id + 2)",
        "ALTER TABLE a ADD x INT, CHANGE g h INT AS (id) VIRTUAL",
    ] {
        assert_eq!(read(text), harms(&["shop.a"], Harm::Generated), "{text}");
    }
}

#[test]
fn changes_of_a_table_that_keep_its_rows() {
    for text in [
        "ALTER TABLE a ADD g INT AS (id + 2) STORED",
        "ALTER TABLE a MODIFY b VARCHAR(9) DEFAULT (CAST(1 AS CHAR)) COMMENT 'as'",
        "ALTER TABLE a ADD COLUMN b INT DEFAULT 3, DROP COLUMN c",
        "ALTER TABLE a RENAME COLUMN b TO c",
        "ALTER TABLE a RENAME INDEX b TO c",
        "ALTER TABLE a ENGINE = InnoDB",
        "ALTER TABLE a COMMENT 'x, RENAME TO b'",
        "ALTER TABLE a COMMENT 'it''s \\', DROP PARTITION p'",
        "ALTER TABLE a ADD PARTITION (PARTITION p VALUES LESS THAN (3))",
        "ALTER TABLE a ADD FOREIGN KEY (x) REFERENCES b (y) ON DELETE RESTRICT",
        "/*!40000 ALTER TABLE `a` DISABLE KEYS */",
    ] {
        assert_eq!(read(text), Statement::Harmless, "{text}");
    }
}

#[test]
fn quotes_and_comments_follow_the_mode_and_the_version() {
    let text = "DROP TABLE \"t\"";
    assert_eq!(read(text), Statement::Other);
    assert_eq!(
        read_with(text, ANSI_QUOTES),
        harms(&["shop.t"], Harm::Dropped)
    );
    // With the mode, the backslash does not hide the quote after it.
    let text = "ALTER TABLE a COMMENT 'x\\', RENAME TO b";
    assert_eq!(read(text), Statement::Other);
    assert_eq!(
        read_with(text, NO_BACKSLASH_ESCAPES),
        harms(&["shop.a", "shop.b"], Harm::Renamed)
    );
    for (text, tables) in [
        ("DROP TABLE a /*!80403 , b */", &["shop.a", "shop.b"][..]),
        ("DROP TABLE a /*!80404 , b */", &["shop.a"]),
        ("DROP TABLE a /*!100000 , b */", &["shop.a"]),
        ("DROP TABLE a /*! , b */", &["shop.a", "shop.b"]),
        ("DROP -- , x\n TABLE # , y\n a", &["shop.a"]),
    ] {
        assert_eq!(read(text), harms(tables, Harm::Dropped), "{text}");
    }
}
