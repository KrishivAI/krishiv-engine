// SPDX-License-Identifier: Apache-2.0
//! Tests of the folders and of the records about them, with the records in a local folder.

use iceberg::TableCreation;
use iceberg::spec::{NestedField, PrimitiveType, Schema, TableMetadataBuilder, Type};

use super::super::super::data_file::DataLocations;
use super::super::records::tests::Sink;
use super::*;

const PREFIX: &str = "krishiv-stream/00000000-0000-0000-0000-000000000005/s1/";

fn folders(sink: &Sink) -> Folders {
    let id = TouchedId {
        generation: 3,
        task: 2,
        attempt: 0,
        n: 0,
    };
    let name = SinkId::parse("s1").unwrap();
    Folders::new(
        sink.records.clone(),
        QueryId(5),
        &name,
        WriterId([0xab; 16]),
        id,
    )
}

fn table(name: &str, properties: &[(&str, &str)]) -> TableMetadata {
    let id = NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long));
    let schema = Schema::builder().with_fields([id.into()]).build().unwrap();
    let properties = properties
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
    let creation = TableCreation::builder()
        .name(name.to_owned())
        .location(format!("s3://b/{name}"))
        .schema(schema)
        .properties(properties.collect::<std::collections::HashMap<_, _>>())
        .build();
    let made = TableMetadataBuilder::from_table_creation(creation).unwrap();
    made.build().unwrap().metadata
}

/// The sink's folder in `table`, whose data path is `data`.
fn prefix(data: &str, table: &TableMetadata) -> String {
    format!("{data}/{PREFIX}{}/", table.uuid())
}

fn target(name: &str) -> Target {
    Target {
        namespace: vec!["a.b".to_owned()],
        table: name.to_owned(),
    }
}

/// The records of the attempt: number and the tables' prefixes.
fn recorded(sink: &Sink) -> Vec<(u64, Vec<String>)> {
    let found = sink.run(sink.records.touched_before(4)).unwrap();
    assert!(found.unreadable.is_empty());
    let prefixes = |t: Touched| t.folders.into_iter().map(|f| f.prefix).collect();
    let records = found.records.into_iter();
    records.map(|(id, t)| (id.n, prefixes(t))).collect()
}

#[test]
fn a_file_is_in_the_folder_of_its_epoch() {
    let sink = Sink::new();
    let folders = folders(&sink);
    let object_store = [
        ("write.object-storage.enabled", "true"),
        ("write.data.path", "s3://other/x/"),
    ];
    let hashed = [
        ("write.object-storage.enabled", "TRUE"),
        ("write.object-storage.path", "s3://hashed/y/"),
        ("write.folder-storage.path", "s3://folder/z"),
    ];
    for (properties, data) in [
        (&[][..], "s3://b/t/data"),
        (&[("write.data.path", "s3://other/x/")], "s3://other/x"),
        (&object_store, "s3://other/x"),
        (&hashed, "s3://hashed/y"),
        // Without hashed paths their root is not the table's.
        (&hashed[1..], "s3://folder/z"),
    ] {
        let table = table("t", properties);
        let to = folders.redirect(&table, 9).unwrap();
        let place = DataLocations::for_table(&to).unwrap().unpartitioned("f");
        let writer = "ab".repeat(16);
        assert_eq!(place, format!("{}g3-{writer}/e9/f", prefix(data, &table)));
        assert_eq!(to.current_schema_id(), table.current_schema_id());
    }
}

#[test]
fn two_tables_with_one_data_path_have_folders_of_their_own() {
    let sink = Sink::new();
    let folders = folders(&sink);
    let shared = [("write.data.path", "s3://b/shared")];
    let (a, b) = (table("a", &shared), table("b", &shared));
    let (ta, tb) = (target("a"), target("b"));
    sink.run(folders.enter([(&ta, "ua", &a), (&tb, "ub", &b)]))
        .unwrap();
    let (fa, fb) = (prefix("s3://b/shared", &a), prefix("s3://b/shared", &b));
    assert_ne!(fa, fb);
    assert_eq!(recorded(&sink), [(0, vec![fa, fb])]);
}

#[test]
fn a_table_is_recorded_once_and_the_tables_of_a_batch_together() {
    let sink = Sink::new();
    let folders = folders(&sink);
    let (a, b) = (table("a", &[]), table("b", &[]));
    let moved = a.clone().into_builder(None);
    let to = [("write.data.path".to_owned(), "s3://b/new".to_owned())];
    let moved = moved.set_properties(to.into()).unwrap().build().unwrap();
    let moved = moved.metadata;
    let (ta, tb) = (target("a"), target("b"));
    let enter = |tables: Vec<_>| sink.run(folders.enter(tables)).unwrap();
    enter(vec![]);
    assert_eq!(recorded(&sink), []);

    enter(vec![(&ta, "ua", &a), (&tb, "ub", &b), (&ta, "ua", &a)]);
    enter(vec![(&tb, "ub", &b)]);
    let first = (
        0,
        vec![prefix("s3://b/a/data", &a), prefix("s3://b/b/data", &b)],
    );
    assert_eq!(recorded(&sink), std::slice::from_ref(&first));

    // The table's data path changed: its files go to another place now.
    enter(vec![(&ta, "ua", &moved), (&tb, "ub", &b)]);
    assert_eq!(
        recorded(&sink),
        [first, (1, vec![prefix("s3://b/new", &a)])]
    );

    let found = sink.run(sink.records.touched_before(4)).unwrap();
    let folder = &found.records.values().next().unwrap().folders[0];
    assert_eq!((folder.uuid.as_str(), folder.table.as_str()), ("ua", "a"));
    assert_eq!(folder.namespace, ["a.b"]);
}

#[test]
fn a_table_whose_record_failed_is_not_entered() {
    let sink = Sink::new();
    let folders = folders(&sink);
    let (a, name) = (table("a", &[]), target("a"));
    // A file where the records' folder has to be.
    sink.put("touched", b"");
    sink.run(folders.enter([(&name, "ua", &a)])).unwrap_err();
    std::fs::remove_file(sink.file("touched")).unwrap();
    sink.run(folders.enter([(&name, "ua", &a)])).unwrap();
    assert_eq!(recorded(&sink).len(), 1);
}
