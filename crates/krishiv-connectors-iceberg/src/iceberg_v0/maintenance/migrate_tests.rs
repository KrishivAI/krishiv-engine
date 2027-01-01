// SPDX-License-Identifier: Apache-2.0
//! Unit tests of `migrate`'s decisions: the new table's definition, its location, the backup's name. What a failed or
//! stopped call leaves is tested in `migrate_golden_tests.rs`.

use krishiv_plan::analyzer::TableColumn;
use krishiv_types::parse_data_type;

use super::super::add_files::NAME_MAPPING;
use super::*;

fn source(properties: &[(&str, &str)]) -> ProcedureSource {
    let column = |name: &str, ty: &str| TableColumn::new(name, parse_data_type(ty).unwrap(), false);
    ProcedureSource::new("file:/wh/src".to_owned(), Some("parquet".to_owned())).with_definition(
        "ns.src".to_owned(),
        vec![column("id", "bigint"), column("c", "char(3)")],
        BTreeMap::from([("id".to_owned(), "the key".to_owned())]),
        pairs(properties).into_iter().collect(),
    )
}

fn pairs(properties: &[(&str, &str)]) -> Vec<(String, String)> {
    properties
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn the_new_table_keeps_the_sources_definition_and_properties() {
    let source = source(&[
        ("mine", "1"),
        ("gc.enabled", "true"),
        ("write.data.path", "/elsewhere"),
        ("path", "file:/wh/src"),
        ("location", "file:/wh/src"),
        ("transient_lastDdlTime", "17"),
        ("serialization.format", "1"),
        ("migrated", "no"),
    ]);
    let (table, mapping) = new_table(&source, None, &[]);
    let mut properties = table.properties.clone();
    assert_eq!(properties.remove(NAME_MAPPING), mapping);
    assert!(mapping.is_some());
    let want = [
        ("format-version", "2"),
        ("gc.enabled", "true"),
        ("migrated", "true"),
        ("mine", "1"),
        ("write.data.path", "/elsewhere"),
    ];
    assert_eq!(properties, pairs(&want).into_iter().collect());
    assert_eq!(table.location.as_deref(), Some("file:/wh/src"));
    assert!(table.columns.iter().all(|c| c.nullable));
    assert_eq!(table.column_comments["id"], "the key");
}

#[test]
fn the_calls_properties_win_but_for_migrated() {
    let call = pairs(&[
        ("mine", "2"),
        ("migrated", "no"),
        ("format-version", "1"),
        ("provider", "x"),
        ("location", "/moved"),
        (NAME_MAPPING, "[]"),
    ]);
    let (table, mapping) = new_table(&source(&[("mine", "1")]), Some("/moved".to_owned()), &call);
    assert_eq!(mapping, None, "the caller's mapping is not ours to check");
    let want = [
        ("format-version", "1"),
        ("migrated", "true"),
        ("mine", "2"),
        (NAME_MAPPING, "[]"),
    ];
    assert_eq!(table.properties, pairs(&want).into_iter().collect());
    assert_eq!(table.location.as_deref(), Some("/moved"));
}

#[test]
fn the_location_is_the_calls_or_the_sources() {
    let args = |properties: &[(&str, &str)]| {
        vec![
            ProcedureValue::String("ns.src".to_owned()),
            ProcedureValue::StringMap(pairs(properties)),
        ]
    };
    assert_eq!(location(&args(&[("a", "b")])), None);
    assert_eq!(
        location(&args(&[("location", "/a"), ("location", "/b")])).as_deref(),
        Some("/b")
    );
    let (table, _) = new_table(&source(&[]), Some(String::new()), &[]);
    assert_eq!(table.location.as_deref(), Some("file:/wh/src"));
}

#[test]
fn the_backup_is_a_name_in_the_sources_namespace() {
    let names = |table: &str, backup: Option<&str>| {
        let backup = backup.map(|b| ProcedureValue::String(b.to_owned()));
        Names::new(table, &source(&[]), backup.as_ref())
            .map(|n| (n.backup, n.shown_backup))
            .map_err(|e| e.to_string())
    };
    let named = |a: &str, b: &str| Ok((a.to_owned(), b.to_owned()));
    for table in ["src", "ns.src", "spark_catalog.ns.src", "ns.`src`"] {
        assert_eq!(
            names(table, None),
            named("src_BACKUP_", "ns.src_BACKUP_"),
            "{table}"
        );
    }
    assert_eq!(names("ns.src", Some("old")), named("old", "ns.old"));
    let empty = names("ns.src", Some("")).unwrap_err();
    assert!(empty.contains("backup_table_name"), "{empty}");
    let same = names("ns.src", Some("SRC")).unwrap_err();
    assert!(
        same.contains(
            "Cannot rename ns.src as ns.SRC for backup. The backup table already exists."
        ),
        "{same}"
    );
}
