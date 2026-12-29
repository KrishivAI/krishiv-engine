// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::dialect::PostgreSql;
use crate::options::Release;

const ANY_CASE: Names = Names {
    case_sensitive: false,
};
const EXACT: Names = Names {
    case_sensitive: true,
};

fn field(name: &str, column_type: Option<ColumnType>, nullable: bool) -> Field {
    Field {
        name: name.to_owned(),
        column_type,
        nullable,
    }
}

fn create(
    fields: &[Field],
    given: &[(&str, ColumnType)],
    names: Names,
) -> Result<String, ColumnError> {
    let given: Vec<_> = given
        .iter()
        .map(|(name, column_type)| ((*name).to_owned(), column_type.clone()))
        .collect();
    let rules = TypeRules {
        release: Release::V4_2,
        legacy_postgres_datetime: false,
    };
    create_list(&PostgreSql, fields, &given, names, rules)
}

#[test]
fn a_column_list() {
    let fields = [
        field("id", Some(ColumnType::Long), false),
        field("na\"me", Some(ColumnType::String), true),
    ];
    assert_eq!(
        create(&fields, &[], ANY_CASE).unwrap(),
        "\"id\" BIGINT NOT NULL, \"na\"\"me\" TEXT"
    );
    assert_eq!(
        create(&fields, &[("ID", ColumnType::Char(4))], ANY_CASE).unwrap(),
        "\"id\" CHAR(4) NOT NULL, \"na\"\"me\" TEXT"
    );
}

#[test]
fn given_types_are_checked() {
    let fields = [field("id", Some(ColumnType::Long), true)];
    let int = ColumnType::Int;
    assert_eq!(
        create(&fields, &[("ID", int.clone())], EXACT),
        Err(ColumnError::Unknown("ID".to_owned()))
    );
    assert_eq!(
        create(&fields, &[("x", int.clone()), ("X", int)], ANY_CASE),
        Err(ColumnError::Duplicate("X".to_owned()))
    );
}

#[test]
fn a_given_type_stands_in_for_one_the_database_lacks() {
    let fields = [field("m", None, true)];
    assert_eq!(
        create(&fields, &[], ANY_CASE),
        Err(ColumnError::NoType("m".to_owned()))
    );
    assert_eq!(
        create(&fields, &[("m", ColumnType::String)], ANY_CASE).unwrap(),
        "\"m\" TEXT"
    );
}

#[test]
fn an_insert_uses_the_spelling_of_the_table() {
    let fields = [field("B", None, true), field("a", None, true)];
    let table = ["A".to_owned(), "b".to_owned(), "c".to_owned()];
    assert_eq!(
        insert_names(&fields, Some(&table), ANY_CASE).unwrap(),
        ["b", "A"]
    );
    assert_eq!(
        insert_names(&fields, Some(&table), EXACT),
        Err(ColumnError::NotInTable("B".to_owned()))
    );
    assert_eq!(insert_names(&fields, None, EXACT).unwrap(), ["B", "a"]);
}
