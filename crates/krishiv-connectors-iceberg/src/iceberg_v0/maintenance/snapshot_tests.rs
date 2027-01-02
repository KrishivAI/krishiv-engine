// SPDX-License-Identifier: Apache-2.0
//! Unit tests of `snapshot`'s decisions: the destination's name, the location, the new table's definition.

use krishiv_types::parse_data_type;

use super::*;

fn column(name: &str, data_type: &str) -> TableColumn {
    TableColumn::new(name, parse_data_type(data_type).unwrap(), false)
}

fn source(columns: Vec<TableColumn>, properties: &[(&str, &str)]) -> ProcedureSource {
    let properties = properties
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    ProcedureSource::new("file:/wh/src".to_owned(), Some("parquet".to_owned())).with_definition(
        "ns.src".to_owned(),
        columns,
        BTreeMap::new(),
        properties,
    )
}

fn destination(catalog: &str, current: &str, table: &str) -> Result<(), String> {
    let ctx =
        ProcedureContext::new(catalog.to_owned(), None).with_current_catalog(current.to_owned());
    check_destination(&ctx, table, &source(Vec::new(), &[])).map_err(|e| e.to_string())
}

#[test]
fn the_mapping_of_nested_columns_is_the_one_add_files_writes() {
    let columns = [
        column("a", "int"),
        column("s", "struct<x:int,y:array<string>>"),
        column("m", "map<string,struct<z:int>>"),
    ];
    // Ids as Java's `assignFreshIds`: the fields of a struct first, then what is inside each.
    let schema: iceberg::spec::Schema = serde_json::from_value(serde_json::json!({
        "type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "a", "required": false, "type": "int"},
            {"id": 2, "name": "s", "required": false, "type": {"type": "struct", "fields": [
                {"id": 4, "name": "x", "required": false, "type": "int"},
                {"id": 5, "name": "y", "required": false, "type":
                    {"type": "list", "element-id": 6, "element-required": false, "element": "string"}},
            ]}},
            {"id": 3, "name": "m", "required": false, "type": {
                "type": "map", "key-id": 7, "key": "string", "value-id": 8, "value-required": false,
                "value": {"type": "struct", "fields": [
                    {"id": 9, "name": "z", "required": false, "type": "int"}]}}},
        ]
    }))
    .unwrap();
    assert_eq!(mapping_of(&columns), mapping_json(&schema));
}

#[test]
fn a_destination_is_a_table_of_the_procedures_catalog() {
    for (catalog, current, table) in [
        ("cat", "spark_catalog", "cat.ns.dst"),
        ("cat", "cat", "ns.dst"),
        ("cat", "cat", "a.b.dst"),
        ("cat", "spark_catalog", "CAT.a.b.dst"),
        // The source is the session catalog's, so this is another table.
        ("cat", "cat", "ns.src"),
        ("spark_catalog", "spark_catalog", "ns.dst"),
    ] {
        assert_eq!(destination(catalog, current, table), Ok(()), "{table}");
    }
    for (catalog, current, table, text) in [
        ("cat", "cat", "dst", "Invalid table identifier: dst"),
        ("cat", "cat", "cat.dst", "Invalid table identifier: cat.dst"),
        ("cat", "cat", "ns..dst", "Invalid table identifier"),
        (
            "cat",
            "spark_catalog",
            "no.ns.dst",
            "Invalid table identifier",
        ),
        ("cat", "spark_catalog", "ns.dst", "write 'cat.ns.dst'"),
        (
            "spark_catalog",
            "spark_catalog",
            "cat.ns.dst",
            "Invalid table identifier",
        ),
        (
            "spark_catalog",
            "spark_catalog",
            "NS.SRC",
            "same name as the source",
        ),
    ] {
        let error = destination(catalog, current, table).unwrap_err();
        assert!(error.contains(text), "{table}: {error}");
    }
}

#[test]
fn a_location_that_shares_a_folder_with_the_source_is_refused() {
    for (location, source) in [
        ("file:/wh/src2", "file:/wh/src"),
        ("s3://b/x", "s3://c/x"),
        ("s3://b/x/../y", "s3://b/x"),
        ("hdfs://n/x", "s3://n/x"),
    ] {
        assert!(check_location(location, source).is_ok(), "{location}");
    }
    for (location, source, text) in [
        ("file:/wh/src", "file:/wh/src", "cannot be same as"),
        ("file:/wh/src/", "file:/wh/src", "would overlap"),
        ("file:///wh/src/in", "file:/wh/src", "would overlap"),
        ("/wh", "file:/wh/src", "would overlap"),
        ("s3a://b/x/in", "s3://b/x", "would overlap"),
        ("s3://b/y/../x", "s3://b/x", "would overlap"),
    ] {
        let error = check_location(location, source).unwrap_err().to_string();
        assert!(error.contains(text), "{location}: {error}");
    }
}

#[test]
fn the_new_table_keeps_the_sources_properties_but_its_locations() {
    let from = source(
        vec![column("id", "bigint")],
        &[
            ("mine", "1"),
            ("theirs", "1"),
            ("write.data.path", "/elsewhere"),
            ("transient_lastDdlTime", "1"),
            ("gc.enabled", "true"),
        ],
    );
    let call = [
        ("mine", "2"),
        ("snapshot", "no"),
        ("location", "/own"),
        ("format-version", "3"),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()));
    let (table, mapping) = new_table(&from, None, &call);
    let expected: BTreeMap<String, String> = [
        ("mine", "2"),
        ("theirs", "1"),
        ("gc.enabled", "false"),
        ("snapshot", "true"),
        ("format-version", "3"),
        (NAME_MAPPING, mapping.as_deref().unwrap()),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .into();
    assert_eq!(table.properties, expected);
    assert!(table.columns[0].nullable);
}

#[test]
fn a_name_mapping_of_the_source_is_kept() {
    let from = source(vec![column("id", "bigint")], &[(NAME_MAPPING, "[]")]);
    let (table, mapping) = new_table(&from, None, &[]);
    assert_eq!(mapping, None);
    assert_eq!(table.properties[NAME_MAPPING], "[]");
    assert_eq!(table.properties["format-version"], "2");
}

#[test]
fn the_write_paths_of_the_call_are_its_write_locations() {
    let properties = [
        ("write.data.path", "s3://b/d"),
        ("location", "s3://b/t"),
        ("write.metadata.path", "s3://b/m"),
        ("write.format.default", "parquet"),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()));
    let string = |s: &str| ProcedureValue::String(s.to_owned());
    let args = [
        string("src"),
        string("c"),
        ProcedureValue::Null,
        ProcedureValue::StringMap(properties.to_vec()),
    ];
    assert_eq!(write_locations(&args), ["s3://b/d", "s3://b/m"]);
    assert!(write_locations(&args[..3]).is_empty());
}
