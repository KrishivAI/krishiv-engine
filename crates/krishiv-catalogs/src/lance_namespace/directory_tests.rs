// SPDX-License-Identifier: Apache-2.0
//! The directory form: a table's states, what each change does to its files, and the refusals.

use std::sync::Arc;
use std::time::Duration;

use futures::TryStreamExt as _;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};

use super::*;

fn directory(store: &Arc<dyn ObjectStore>, max_entries: usize) -> NamespaceDirectory {
    NamespaceDirectory::new(
        "lake",
        Arc::clone(store),
        Path::from("root"),
        "memory:///root",
        Duration::from_secs(5),
        max_entries,
    )
}

/// An in-memory store holding `objects` below the root.
fn store(objects: &[&str]) -> Arc<dyn ObjectStore> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for object in objects {
        put(&store, object);
    }
    store
}

fn put(store: &Arc<dyn ObjectStore>, object: &str) {
    block_on(store.put(&Path::from(format!("root/{object}")), "x".into())).unwrap();
}

/// Every object in the store, sorted.
fn objects(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    let mut all: Vec<String> = block_on(
        store
            .list(None)
            .map_ok(|o| o.location.to_string())
            .try_collect(),
    )
    .unwrap();
    all.sort();
    all
}

fn class(error: &KrishivError) -> &str {
    error.error_class().name()
}

#[test]
fn an_unwritten_root_has_no_tables() {
    let dir = directory(&store(&[]), 10);
    assert!(block_on(dir.list_tables()).unwrap().is_empty());
    assert!(block_on(dir.describe_table("t")).unwrap().is_none());
}

#[test]
fn listed_and_described_by_state() {
    let store = store(&[
        "written.lance/_versions/1.manifest",
        "written.lance/data/a.lance",
        "declared.lance/.lance-reserved",
        "gone.lance/_versions/1.manifest",
        "gone.lance/.lance-deregistered",
        "other/file.parquet",
    ]);
    let dir = directory(&store, 10);
    let mut names = block_on(dir.list_tables()).unwrap();
    names.sort();
    assert_eq!(names, ["declared", "written"]);

    let written = block_on(dir.describe_table("written")).unwrap().unwrap();
    assert_eq!(written.location, "memory:///root/written.lance");
    assert_eq!(written.only_declared, Some(false));
    let declared = block_on(dir.describe_table("declared")).unwrap().unwrap();
    assert_eq!(declared.only_declared, Some(true));
    // Names are exact, and a table taken out of the catalog is not in it.
    for absent in ["gone", "Written", "other"] {
        assert!(
            block_on(dir.describe_table(absent)).unwrap().is_none(),
            "{absent}"
        );
    }
}

#[test]
fn deregistering_keeps_the_files_and_the_name() {
    let store = store(&["t.lance/_versions/1.manifest"]);
    let dir = directory(&store, 10);
    block_on(dir.deregister_table("t")).unwrap();
    assert!(block_on(dir.describe_table("t")).unwrap().is_none());
    assert!(objects(&store).contains(&"root/t.lance/_versions/1.manifest".to_owned()));
    // Declaring over the kept files would take them for the new table's.
    assert!(block_on(dir.declare_table("t")).is_err());
    assert!(matches!(
        block_on(dir.deregister_table("t")),
        Err(NamespaceWriteError::NotFound)
    ));
}

#[test]
fn a_deregistered_table_can_still_be_dropped_with_its_files() {
    let store = store(&["t.lance/_versions/1.manifest"]);
    let dir = directory(&store, 10);
    block_on(dir.deregister_table("t")).unwrap();
    block_on(dir.drop_table("t")).unwrap();
    assert!(
        !objects(&store)
            .iter()
            .any(|o| o.starts_with("root/t.lance/"))
    );
    block_on(dir.declare_table("t")).unwrap();
}

#[test]
fn declaring_reserves_a_name_once() {
    let dir = directory(&store(&[]), 10);
    block_on(dir.declare_table("t")).unwrap();
    let table = block_on(dir.describe_table("t")).unwrap().unwrap();
    assert_eq!(table.only_declared, Some(true));
    assert!(matches!(
        block_on(dir.declare_table("t")),
        Err(NamespaceWriteError::AlreadyExists)
    ));
}

#[test]
fn dropping_deletes_only_that_table() {
    let store = store(&[
        "t.lance/_versions/1.manifest",
        "t.lance/data/a.lance",
        "t2.lance/_versions/1.manifest",
    ]);
    let dir = directory(&store, 10);
    block_on(dir.drop_table("t")).unwrap();
    assert_eq!(objects(&store), ["root/t2.lance/_versions/1.manifest"]);
    assert!(matches!(
        block_on(dir.drop_table("t")),
        Err(NamespaceWriteError::NotFound)
    ));
}

/// A local delete leaves the folders, which must not count as a table.
#[cfg(unix)]
#[test]
fn a_dropped_local_table_frees_its_name() {
    let temp = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(temp.path()).unwrap());
    put(&store, "t.lance/_versions/1.manifest");
    put(&store, "t.lance/data/a.lance");
    let dir = directory(&store, 10);
    block_on(dir.drop_table("t")).unwrap();
    assert!(block_on(dir.describe_table("t")).unwrap().is_none());
    assert!(block_on(dir.list_tables()).unwrap().is_empty());
    block_on(dir.declare_table("t")).unwrap();
}

#[test]
fn a_root_with_a_manifest_table_is_refused() {
    let store = store(&[
        "__manifest/_versions/1.manifest",
        "t.lance/_versions/1.manifest",
    ]);
    let dir = directory(&store, 10);
    let listed = block_on(dir.list_tables()).unwrap_err();
    assert_eq!(class(&listed), "KRISHIV_UNSUPPORTED_FEATURE", "{listed}");
    let described = block_on(dir.describe_table("t")).unwrap_err();
    assert_eq!(class(&described), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(block_on(dir.drop_table("t")).is_err());
    assert_eq!(objects(&store).len(), 2);
}

#[test]
fn a_listing_over_the_limit_is_refused() {
    let store = store(&[
        "a.lance/_versions/1.manifest",
        "b.lance/_versions/1.manifest",
        "c.lance/_versions/1.manifest",
    ]);
    let error = block_on(directory(&store, 2).list_tables()).unwrap_err();
    assert_eq!(class(&error), "KRISHIV_CATALOG_LIMIT_EXCEEDED");
}

#[test]
fn a_name_that_is_no_folder_name_reaches_no_object() {
    let store = store(&["t.lance/_versions/1.manifest"]);
    let dir = directory(&store, 10);
    for name in ["", "..", "a/b", "../root/t"] {
        assert!(
            !matches!(block_on(dir.describe_table(name)), Ok(Some(_))),
            "{name}"
        );
        assert!(block_on(dir.drop_table(name)).is_err(), "{name}");
    }
    assert_eq!(objects(&store).len(), 1);
}
