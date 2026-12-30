// SPDX-License-Identifier: Apache-2.0

use super::*;

const RULES: TypeRules = TypeRules {
    release: Release::V4_2,
    legacy: false,
};

#[test]
fn a_url_names_its_dialect() {
    assert!(of("jdbc:postgresql://h/db").is_some());
    assert!(of("JDBC:PostgreSQL:db").is_some());
    for (url, database) in [
        ("jdbc:mysql://h/db", Database::MySql),
        ("jdbc:SQLServer://h;databaseName=db", Database::SqlServer),
        ("jdbc:oracle:thin:@//h/db", Database::Oracle),
    ] {
        assert_eq!(of(url).map(Dialect::database), Some(database));
    }
    assert!(of("jdbc:db2://h/db").is_none());
    assert!(of("jdbc:é").is_none());
}

#[test]
fn postgres_types() {
    let array = |element| ColumnType::Array(Box::new(element));
    for (column, expected) in [
        (ColumnType::Byte, "SMALLINT"),
        (ColumnType::Float, "FLOAT4"),
        (ColumnType::Decimal(38, 18), "NUMERIC(38,18)"),
        (ColumnType::Varchar(9), "VARCHAR(9)"),
        (ColumnType::Timestamp, "TIMESTAMP WITH TIME ZONE"),
        (ColumnType::TimestampNtz, "TIMESTAMP"),
        (array(ColumnType::Int), "INTEGER[]"),
        (array(array(ColumnType::String)), "TEXT[][]"),
    ] {
        assert_eq!(
            PostgreSql.write_type(&column, RULES).as_deref(),
            Some(expected)
        );
    }
}

#[test]
fn postgres_types_that_depend_on_the_rules() {
    let legacy = TypeRules {
        legacy: true,
        ..RULES
    };
    let newest = TypeRules {
        release: Release::V4_3,
        ..RULES
    };
    let of = |column: ColumnType, rules| PostgreSql.write_type(&column, rules);
    assert_eq!(
        of(ColumnType::Timestamp, legacy).as_deref(),
        Some("TIMESTAMP")
    );
    assert_eq!(of(ColumnType::Time(6), RULES), None);
    assert_eq!(
        of(ColumnType::Array(Box::new(ColumnType::Time(6))), RULES),
        None
    );
    assert_eq!(of(ColumnType::Time(6), newest).as_deref(), Some("TIME(6)"));
    assert_eq!(
        of(ColumnType::TimestampNanos(9), newest).as_deref(),
        Some("TIMESTAMP(9)")
    );
}

#[test]
fn postgres_statements() {
    let d = PostgreSql;
    assert_eq!(d.exists_text("s.t --"), "SELECT 1 FROM s.t --\nWHERE 1=0");
    assert_eq!(d.truncate_text("t", None), "TRUNCATE TABLE ONLY t");
    assert_eq!(d.truncate_text("t", Some(false)), "TRUNCATE TABLE ONLY t");
    assert_eq!(
        d.truncate_text("t", Some(true)),
        "TRUNCATE TABLE ONLY t\nCASCADE"
    );
    assert_eq!(
        d.comment_text("t", "it's").as_deref(),
        Some("COMMENT ON TABLE t\nIS 'it''s'")
    );
}

#[test]
fn an_insert_numbers_its_parameters_row_by_row() {
    let columns = ["a".to_owned(), "b\"c".to_owned()];
    assert_eq!(
        PostgreSql.insert_text("t", &columns, 2),
        "INSERT INTO t\n(\"a\",\"b\"\"c\") VALUES ($1,$2),($3,$4)"
    );
}

#[test]
fn an_insert_stays_within_the_parameter_limit() {
    assert_eq!(PostgreSql.rows_per_insert(1000, 3), 1000);
    assert_eq!(PostgreSql.rows_per_insert(1000, 100), 655);
    assert_eq!(PostgreSql.rows_per_insert(1000, 0), 1000);
    assert_eq!(PostgreSql.rows_per_insert(5, 70_000), 1);
}

/// What Spark 4.0.0 to 4.3.0 return from `getJDBCType`, with the fallback `getCommonJDBCType`.
#[test]
fn types_of_the_other_databases() {
    for (column, mysql, sqlserver, oracle) in [
        (ColumnType::Boolean, "BIT(1)", "BIT", "NUMBER(1)"),
        (ColumnType::Byte, "TINYINT", "SMALLINT", "NUMBER(3)"),
        (ColumnType::Short, "SMALLINT", "SMALLINT", "NUMBER(5)"),
        (ColumnType::Int, "INTEGER", "INTEGER", "NUMBER(10)"),
        (ColumnType::Long, "BIGINT", "BIGINT", "NUMBER(19)"),
        (ColumnType::Float, "FLOAT", "REAL", "NUMBER(19, 4)"),
        (
            ColumnType::Double,
            "DOUBLE PRECISION",
            "DOUBLE PRECISION",
            "NUMBER(19, 4)",
        ),
        (
            ColumnType::Decimal(10, 2),
            "DECIMAL(10,2)",
            "DECIMAL(10,2)",
            "DECIMAL(10,2)",
        ),
        (
            ColumnType::String,
            "LONGTEXT",
            "NVARCHAR(MAX)",
            "VARCHAR2(255)",
        ),
        (ColumnType::Char(3), "CHAR(3)", "CHAR(3)", "CHAR(3)"),
        (
            ColumnType::Varchar(9),
            "VARCHAR(9)",
            "VARCHAR(9)",
            "VARCHAR2(9)",
        ),
        (ColumnType::Binary, "BLOB", "VARBINARY(MAX)", "BLOB"),
        (ColumnType::Date, "DATE", "DATE", "DATE"),
        (
            ColumnType::Timestamp,
            "TIMESTAMP",
            "DATETIME",
            "TIMESTAMP WITH LOCAL TIME ZONE",
        ),
        (
            ColumnType::TimestampNtz,
            "DATETIME",
            "DATETIME",
            "TIMESTAMP",
        ),
    ] {
        let of = |dialect: &dyn Dialect| dialect.write_type(&column, RULES);
        assert_eq!(of(&MySql).as_deref(), Some(mysql));
        assert_eq!(of(&SqlServer).as_deref(), Some(sqlserver));
        assert_eq!(of(&Oracle).as_deref(), Some(oracle));
    }
}

#[test]
fn types_of_the_other_databases_that_depend_on_the_rules() {
    let legacy = TypeRules {
        legacy: true,
        ..RULES
    };
    let newest = TypeRules {
        release: Release::V4_3,
        ..RULES
    };
    assert_eq!(
        MySql
            .write_type(&ColumnType::TimestampNtz, legacy)
            .as_deref(),
        Some("TIMESTAMP")
    );
    assert_eq!(
        SqlServer.write_type(&ColumnType::Short, legacy).as_deref(),
        Some("INTEGER")
    );
    assert_eq!(
        Oracle.write_type(&ColumnType::Timestamp, legacy).as_deref(),
        Some("TIMESTAMP")
    );
    let others: [&dyn Dialect; 3] = [&MySql, &SqlServer, &Oracle];
    for dialect in others {
        let of = |column: ColumnType, rules| dialect.write_type(&column, rules);
        assert_eq!(of(ColumnType::Time(6), RULES), None);
        assert_eq!(of(ColumnType::Time(6), newest).as_deref(), Some("TIME(6)"));
        assert_eq!(
            of(ColumnType::TimestampNanos(9), newest).as_deref(),
            Some("TIMESTAMP(9)")
        );
        assert_eq!(
            of(ColumnType::Array(Box::new(ColumnType::Int)), newest),
            None
        );
    }
}

#[test]
fn statements_of_the_other_databases() {
    let columns = ["a`b".to_owned(), "c".to_owned()];
    assert_eq!(
        MySql.insert_text("t", &columns, 2),
        "INSERT INTO t\n(`a``b`,`c`) VALUES (?,?),(?,?)"
    );
    assert_eq!(
        SqlServer.insert_text("t", &columns, 2),
        "INSERT INTO t\n(\"a`b\",\"c\") VALUES (@P1,@P2),(@P3,@P4)"
    );
    assert_eq!(
        Oracle.insert_text("t", &columns, 1),
        "INSERT INTO t\n(\"a`b\",\"c\") VALUES (:1,:2)"
    );
    assert_eq!(MySql.truncate_text("t", Some(true)), "TRUNCATE TABLE t");
    assert_eq!(SqlServer.truncate_text("t", Some(true)), "TRUNCATE TABLE t");
    assert_eq!(
        Oracle.truncate_text("t", Some(true)),
        "TRUNCATE TABLE t\nCASCADE"
    );
    assert_eq!(
        MySql.comment_text("t", "it's").as_deref(),
        Some("ALTER TABLE t\nCOMMENT = 'it''s'")
    );
    assert_eq!(SqlServer.comment_text("t", "c"), None);
}

#[test]
fn a_backslash_cannot_end_a_mysql_comment() {
    for (comment, stored) in [
        (r"a\b", r"a\b"),
        (r"a\'b", r"a\\''b"),
        (r"a\\'b", r"a\\''b"),
        (r"a\", r"a\\"),
        (r"a\\", r"a\\"),
        (r"x\', DROP COLUMN a -- ", r"x\\'', DROP COLUMN a -- "),
    ] {
        assert_eq!(
            MySql.comment_text("t", comment).unwrap(),
            format!("ALTER TABLE t\nCOMMENT = '{stored}'"),
            "{comment}"
        );
    }
}

#[test]
fn an_insert_stays_within_the_row_limit() {
    assert_eq!(SqlServer.rows_per_insert(5000, 1), 1000);
    assert_eq!(SqlServer.rows_per_insert(5000, 3), 699);
    assert_eq!(Oracle.rows_per_insert(5000, 1), 1);
}

#[test]
fn a_missing_table_is_told_from_other_errors() {
    let error = |state, number, message| Failure {
        state,
        number,
        message,
    };
    assert!(PostgreSql.is_not_found(error(Some("42P01"), None, "")));
    assert!(!PostgreSql.is_not_found(error(None, Some(1146), "")));
    assert!(MySql.is_not_found(error(Some("42S02"), Some(1146), "")));
    // An unknown database.
    assert!(!MySql.is_not_found(error(Some("42000"), Some(1049), "")));
    assert!(SqlServer.is_not_found(error(None, Some(208), "")));
    assert!(!SqlServer.is_not_found(error(None, Some(229), "")));
    assert!(Oracle.is_not_found(error(None, None, "ORA-00942: table or view does not exist")));
    assert!(!Oracle.is_not_found(error(None, None, "ORA-01017: invalid credential")));
}
