// SPDX-License-Identifier: Apache-2.0
//! Databases and tables of a warehouse folder, in memory and in a local folder.

use std::collections::HashMap;

use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::KrishivError;

use super::*;
use crate::{NewPaimonTable, PaimonWarehouse};

fn warehouse(store: Arc<dyn ObjectStore>, root: &str) -> (Arc<IoScheduler>, PaimonWarehouse) {
    let sched = IoScheduler::new(IoConfig::default());
    sched.register_store(StoreId::new("file"), store);
    let registry = registry();
    let elsewhere = Arc::new(|_: &str, _| false);
    let files = PaimonFiles::new(sched.context(), registry, BTreeMap::new(), root, elsewhere);
    (sched, PaimonWarehouse::new(files).unwrap())
}

fn table(options: &[(&str, &str)]) -> NewPaimonTable {
    let name = Field::new("name", DataType::Utf8, true).with_metadata(HashMap::from([
        (
            "__CHAR_VARCHAR_TYPE_STRING".to_owned(),
            "varchar(7)".to_owned(),
        ),
        ("comment".to_owned(), "a name".to_owned()),
    ]));
    NewPaimonTable {
        columns: Schema::new(vec![Field::new("k", DataType::Int32, true), name]),
        partition_columns: Vec::new(),
        options: options
            .iter()
            .map(|&(key, value)| (key.to_owned(), value.to_owned()))
            .collect(),
        comment: Some("ours".to_owned()),
    }
}

fn class<T: std::fmt::Debug>(result: Result<T, KrishivError>) -> ErrorClass {
    result.unwrap_err().error_class()
}

async fn life(w: &PaimonWarehouse) {
    assert!(w.databases().await.unwrap().is_empty());
    w.create_database("a").await.unwrap();
    w.create_database("b").await.unwrap();
    assert_eq!(w.databases().await.unwrap(), ["a", "b"]);
    assert_eq!(
        class(w.create_database("a").await),
        ErrorClass::SchemaAlreadyExists
    );
    assert_eq!(class(w.tables("c").await), ErrorClass::SchemaNotFound);

    let keyed = || table(&[("primary-key", "k"), ("bucket", "2")]);
    assert_eq!(
        class(w.create_table("c", "t", keyed()).await),
        ErrorClass::SchemaNotFound
    );
    w.create_table("a", "t", keyed()).await.unwrap();
    assert_eq!(
        class(w.create_table("a", "t", keyed()).await),
        ErrorClass::TableOrViewAlreadyExists
    );
    assert_eq!(w.tables("a").await.unwrap(), ["t"]);
    assert!(w.table_exists("a", "t").await.unwrap());
    assert!(!w.table_exists("b", "t").await.unwrap());
    assert_eq!(
        class(w.drop_database("a", false).await),
        ErrorClass::SchemaNotEmpty
    );

    assert!(w.drop_table("a", "t").await.unwrap());
    assert!(!w.drop_table("a", "t").await.unwrap());
    assert!(w.tables("a").await.unwrap().is_empty());
    w.create_table("a", "t", keyed()).await.unwrap();
    w.drop_database("a", true).await.unwrap();
    assert_eq!(w.databases().await.unwrap(), ["b"]);
    w.create_database("a").await.unwrap();
    assert!(w.tables("a").await.unwrap().is_empty());
}

#[tokio::test]
async fn databases_and_tables_in_memory() {
    let (_sched, w) = warehouse(Arc::new(InMemory::new()), "file:/w");
    life(&w).await;
}

/// The local store leaves empty folders behind: they are no database and no table.
#[tokio::test]
async fn databases_and_tables_in_a_local_folder() {
    let dir = tempfile::tempdir().unwrap();
    let root = format!("file:{}", dir.path().display());
    let (_sched, w) = warehouse(Arc::new(LocalFileSystem::new()), &root);
    life(&w).await;
}

#[tokio::test]
async fn the_schema_file_has_the_keys_the_lengths_and_the_comments() {
    let (_sched, w) = warehouse(Arc::new(InMemory::new()), "file:/w");
    w.create_database("a").await.unwrap();
    w.create_table("a", "t", table(&[("primary-key", "k"), ("bucket", "2")]))
        .await
        .unwrap();
    assert_eq!(w.table_location("a", "t"), "file:/w/a.db/t");
    let io = w.io();
    let text = io.new_input("file:/w/a.db/t/schema/schema-0").unwrap();
    let schema: serde_json::Value = serde_json::from_slice(&text.read().await.unwrap()).unwrap();
    assert_eq!(schema["id"], 0);
    assert_eq!(schema["primaryKeys"], serde_json::json!(["k"]));
    assert_eq!(schema["options"], serde_json::json!({"bucket": "2"}));
    assert_eq!(schema["comment"], "ours");
    assert_eq!(schema["fields"][0]["type"], "INT NOT NULL");
    assert_eq!(schema["fields"][1]["type"], "VARCHAR(7)");
    assert_eq!(schema["fields"][1]["description"], "a name");
}

/// A file or folder that is no table is not listed, and a name cannot leave the warehouse.
#[tokio::test]
async fn only_tables_are_listed_and_names_stay_inside() {
    let (_sched, w) = warehouse(Arc::new(InMemory::new()), "file:/w");
    put(w.io(), "file:/w/x.db/notes/readme", b"x").await;
    put(w.io(), "file:/w/other/schema/schema-0", b"{}").await;
    assert!(w.databases().await.unwrap().is_empty());
    put(w.io(), "file:/w/x.db/t/schema/schema-0", b"{}").await;
    assert_eq!(w.databases().await.unwrap(), ["x"]);
    assert_eq!(w.tables("x").await.unwrap(), ["t"]);

    let refused = ErrorClass::UnsupportedFeatureTableOperation;
    for name in ["", " ", "..", "a/b", "a\\b", "a\nb"] {
        assert_eq!(class(w.create_database(name).await), refused, "{name:?}");
        let made = w.create_table("x", name, table(&[])).await;
        assert_eq!(class(made), refused, "{name:?}");
        assert!(!w.table_exists("x", name).await.unwrap());
        assert!(!w.drop_table("x", name).await.unwrap());
    }
}

/// Dropping the only table of a database another engine made keeps the database.
#[tokio::test]
async fn a_database_outlives_its_last_table() {
    let (_sched, w) = warehouse(Arc::new(InMemory::new()), "file:/w");
    put(w.io(), "file:/w/x.db/t/schema/schema-0", b"{}").await;
    assert!(w.drop_table("x", "t").await.unwrap());
    assert_eq!(w.databases().await.unwrap(), ["x"]);
    w.drop_database("x", false).await.unwrap();
    assert!(w.databases().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_table_paimon_does_not_allow_is_refused_and_leaves_nothing() {
    let (_sched, w) = warehouse(Arc::new(InMemory::new()), "file:/w");
    w.create_database("a").await.unwrap();
    let refused = ErrorClass::UnsupportedFeatureTableOperation;
    for options in [[("primary-key", "absent")], [("type", "format-table")]] {
        let made = w.create_table("a", "t", table(&options)).await;
        assert_eq!(class(made), refused, "{options:?}");
    }
    let partitioned = NewPaimonTable {
        partition_columns: vec!["absent".to_owned()],
        ..table(&[])
    };
    let made = w.create_table("a", "t", partitioned).await;
    assert_eq!(class(made), refused);
    assert!(w.tables("a").await.unwrap().is_empty());
}

#[tokio::test]
async fn an_opened_store_serves_its_own_folder_only() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let path = object_store::path::Path::from("lake/a b");
    let open = |root: &str| PaimonFiles::opened(Arc::clone(&store), &path, root);
    assert!(open("s3://bucket/lake/a%20b").is_none());
    assert!(open("s3://bucket/lake").is_none());
    assert!(open("lake/a b").is_none());

    let warehouse = PaimonWarehouse::new(open("s3://bucket/lake/a b").unwrap()).unwrap();
    warehouse.create_database("db").await.unwrap();
    warehouse.create_table("db", "t", table(&[])).await.unwrap();
    assert_eq!(warehouse.databases().await.unwrap(), ["db"]);
    assert_eq!(warehouse.tables("db").await.unwrap(), ["t"]);

    let io = warehouse.io();
    assert!(
        io.exists("s3://bucket/lake/a b/db.db/t/schema/schema-0")
            .await
            .unwrap()
    );
    assert!(io.exists("s3://bucket/elsewhere/x").await.is_err());
    assert!(io.exists("s3://other/lake/a b/x").await.is_err());
}
