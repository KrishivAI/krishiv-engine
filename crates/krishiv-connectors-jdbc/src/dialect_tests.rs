// SPDX-License-Identifier: Apache-2.0

use super::*;

const RULES: TypeRules = TypeRules {
    release: Release::V4_2,
    legacy_postgres_datetime: false,
};

#[test]
fn a_url_names_its_dialect() {
    assert!(of("jdbc:postgresql://h/db").is_some());
    assert!(of("JDBC:PostgreSQL:db").is_some());
    assert!(of("jdbc:mysql://h/db").is_none());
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
        legacy_postgres_datetime: true,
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
        d.comment_text("t", "it's"),
        "COMMENT ON TABLE t\nIS 'it''s'"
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
