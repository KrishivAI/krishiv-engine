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
    for (properties, data) in [
        (&[][..], "s3://b/t/data"),
        (&[("write.data.path", "s3://other/x/")], "s3://other/x"),
        (&object_store, "s3://other/x"),
    ] {
        let table = table("t", properties);
        let to = folders.redirect(&table, 9).unwrap();
        let place = DataLocations::for_table(&to).unwrap().unpartitioned("f");
        let writer = "ab".repeat(16);
        assert_eq!(place, format!("{data}/{PREFIX}g3-{writer}/e9/f"));
        assert_eq!(to.current_schema_id(), table.current_schema_id());
    }
}

#[test]
fn a_table_is_recorded_once_and_the_tables_of_a_batch_together() {
    let sink = Sink::new();
    let folders = folders(&sink);
    let (a, b) = (table("a", &[]), table("b", &[]));
    let moved = table("a", &[("write.data.path", "s3://b/new")]);
    let (ta, tb) = (target("a"), target("b"));
    let enter = |tables: Vec<_>| sink.run(folders.enter(tables)).unwrap();
    enter(vec![]);
    assert_eq!(recorded(&sink), []);

    enter(vec![(&ta, "ua", &a), (&tb, "ub", &b), (&ta, "ua", &a)]);
    enter(vec![(&tb, "ub", &b)]);
    let at = |data: &str| format!("s3://b/{data}/{PREFIX}");
    let first = (0, vec![at("a/data"), at("b/data")]);
    assert_eq!(recorded(&sink), std::slice::from_ref(&first));

    // The table's data path changed: its files go to another place now.
    enter(vec![(&ta, "ua", &moved), (&tb, "ub", &b)]);
    assert_eq!(recorded(&sink), [first, (1, vec![at("new")])]);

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
