// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` on Iceberg tables: how names find columns (`spark.sql.caseSensitive`, names that differ only in case,
//! the parts of arrays and maps), changes of one statement that meet, and the names void partition fields give up.

use super::*;

fn column(name: &str) -> Vec<String> {
    name.split('.').map(str::to_owned).collect()
}

fn drop_column(name: &str) -> TableChange {
    TableChange::DeleteColumn {
        path: column(name),
        if_exists: false,
    }
}

fn nullable(name: &str) -> TableChange {
    TableChange::UpdateColumnNullability {
        path: column(name),
        nullable: true,
    }
}

fn add_typed(name: &str, data_type: &str) -> TableChange {
    let sql = format!("ALTER TABLE cat.db.t ADD COLUMN {name} {data_type}");
    changes_of(&sql).unwrap().remove(0)
}

fn names(meta: &TableMetadata) -> Vec<String> {
    let fields = meta.current_schema().as_struct().fields().iter();
    fields.map(|f| f.name.clone()).collect()
}

/// [`base`] with a column `N` beside `n`, which only a case-sensitive session can add.
fn two_cases() -> Memory {
    let table = Memory::new(base());
    let e = run(&table, &[add_int("N")]).unwrap_err();
    assert_eq!(e.error_class().name(), "FIELD_ALREADY_EXISTS");
    run_with(&table, &[add_int("N")], true).unwrap();
    table
}

#[test]
fn a_case_sensitive_session_finds_only_the_exact_name() {
    let table = Memory::new(base());
    let e = run_with(&table, &[drop_column("N")], true).unwrap_err();
    assert_eq!(e.error_class().name(), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
    assert_eq!(table.requests(), 0);
    run(&table, &[drop_column("N")]).unwrap();
    assert!(!names(&table.metadata()).contains(&"n".to_owned()));

    let table = two_cases();
    run_with(&table, &[drop_column("n")], true).unwrap();
    let left = names(&table.metadata());
    assert!(left.contains(&"N".to_owned()) && !left.contains(&"n".to_owned()));
}

/// Ignoring case, a name that fits two columns is refused, even when it is one of them exactly.
#[test]
fn a_name_that_fits_two_columns_is_ambiguous() {
    let table = two_cases();
    let sent = table.requests();
    let e = run(&table, &[drop_column("n")]).unwrap_err();
    assert_eq!(e.error_class().name(), "AMBIGUOUS_COLUMN_OR_FIELD");
    assert!(e.to_string().contains("`n`"), "{e}");
    assert_eq!(table.requests(), sent);
}

/// `REPLACE COLUMNS` drops every column, also those a name could not tell apart.
#[test]
fn all_columns_go_when_their_names_differ_only_in_case() {
    let table = two_cases();
    run(&table, &[TableChange::DeleteAllColumns, add_int("only")]).unwrap();
    assert_eq!(names(&table.metadata()), ["only"]);
}

/// `element`, `key` and `value` are names of the format, not of the user: they match exactly.
#[test]
fn the_parts_of_arrays_and_maps_match_exactly() {
    let table = Memory::new(base());
    let changes = [
        add_typed("a", "array<struct<x: int, y: int>>"),
        add_typed("m", "map<string, struct<x: int, y: int>>"),
    ];
    run(&table, &changes).unwrap();
    let sent = table.requests();
    for name in ["a.Element.x", "m.Value.x"] {
        run(&table, &[drop_column(name)]).unwrap_err();
    }
    assert_eq!(table.requests(), sent);
    run(
        &table,
        &[drop_column("a.element.x"), drop_column("m.value.x")],
    )
    .unwrap();
}

/// A column that stops being an identifier field may become nullable in the same statement, and not before.
#[test]
fn a_former_identifier_field_becomes_nullable() {
    let table = Memory::new(base());
    let set = TableChange::SetIdentifierFields {
        columns: column("id"),
    };
    run(&table, &[set]).unwrap();
    run(&table, &[nullable("id")]).unwrap_err();
    let unset = TableChange::DropIdentifierFields {
        columns: column("id"),
    };
    run(&table, &[unset, nullable("id")]).unwrap();
    let after = table.metadata();
    let schema = after.current_schema();
    assert!(!schema.field_by_name("id").unwrap().required);
    assert_eq!(schema.identifier_field_ids().count(), 0);
}

/// A parent is looked up in the schema the statement started from (Java's `SchemaUpdate.addColumn`).
#[test]
fn a_field_is_not_added_to_a_struct_of_the_same_statement() {
    let table = Memory::new(base());
    let changes = [add_typed("s", "struct<x: int>"), add_typed("s.y", "int")];
    run(&table, &changes).unwrap_err();
    assert_eq!(table.requests(), 0);
    for change in changes {
        run(&table, &[change]).unwrap();
    }
    let after = table.metadata();
    assert!(after.current_schema().field_by_name("s.y").is_some());
}

/// The names and transforms of a v1 table's partition fields after `statements`; v1 keeps a dropped field as void.
fn v1_fields(statements: &[&str]) -> Vec<String> {
    let golden = golden("4.1.0");
    let cases = golden["cases"].as_array().unwrap();
    let case = cases.iter().find(|c| c["id"] == "part.v1-drop").unwrap();
    let table = Memory::new(metadata_of(&case["before"]));
    for statement in statements {
        let sql = format!("ALTER TABLE cat.db.t {statement}");
        run(&table, &changes_of(&sql).unwrap()).unwrap();
    }
    let after = table.metadata();
    let fields = after.default_partition_spec().fields().iter();
    fields
        .map(|f| format!("{} {} {}", f.field_id, f.name, f.transform))
        .collect()
}

#[test]
fn a_void_field_gives_up_its_name_to_an_added_field() {
    let fields = v1_fields(&[
        "DROP PARTITION FIELD cat",
        "ADD PARTITION FIELD bucket(4, id) AS cat_1000",
        "DROP PARTITION FIELD cat_1000",
        "ADD PARTITION FIELD bucket(8, cat) AS cat",
    ]);
    // `cat` becomes `cat_1000`, which the next void field has, so that one moves on too.
    assert_eq!(
        fields,
        [
            "1000 cat_1000 void",
            "1001 cat_1000_1001 void",
            "1002 cat bucket[8]"
        ]
    );
}

#[test]
fn a_void_field_gives_up_its_name_to_a_renamed_field() {
    let fields = v1_fields(&[
        "DROP PARTITION FIELD cat",
        "ADD PARTITION FIELD bucket(8, cat) AS b",
        "REPLACE PARTITION FIELD b WITH bucket(8, cat) AS cat",
    ]);
    assert_eq!(fields, ["1000 cat_1000 void", "1001 cat bucket[8]"]);
}
