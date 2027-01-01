// SPDX-License-Identifier: Apache-2.0
//! The Paimon library's file access over our stores, in memory and in a local folder.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use krishiv_io::{IoConfig, IoScheduler, StoreId, StoreRegistry};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use paimon::io::FileIO;

use crate::PaimonFiles;
use crate::error::from_paimon;

mod scans;
mod warehouse;

fn registry() -> Arc<StoreRegistry> {
    Arc::new(StoreRegistry::new(Arc::new(Config::default())))
}

/// Files under `root`, all in the store `file`, which is `store`.
fn files(store: Arc<dyn ObjectStore>, root: &str) -> (Arc<IoScheduler>, FileIO) {
    let sched = IoScheduler::new(IoConfig::default());
    sched.register_store(StoreId::new("file"), store);
    let registry = registry();
    let elsewhere = Arc::new(|place: &str, _| place.starts_with("file:/shared/"));
    let files = PaimonFiles::new(sched.context(), registry, BTreeMap::new(), root, elsewhere);
    let io = files.file_io().unwrap();
    (sched, io)
}

async fn put(io: &FileIO, path: &str, bytes: &'static [u8]) {
    let output = io.new_output(path).unwrap();
    output.write(Bytes::from_static(bytes)).await.unwrap();
}

async fn round_trip(io: &FileIO, root: &str) {
    let odd = format!("{root}/k=a%2Fb #1/data-1.parquet");
    put(io, &odd, b"0123456789").await;
    put(io, &format!("{root}/schema/schema-0"), b"{}").await;
    assert!(io.exists(&odd).await.unwrap());
    // `%2F` in a name is not a slash. (The local store refuses to look up a name that ends in `#<digits>`.)
    let decoded = format!("{root}/k=a/b #1/data-1.parquet");
    assert!(!io.exists(&decoded).await.unwrap());
    let status = io.get_status(&odd).await.unwrap();
    assert_eq!((status.size, status.is_dir), (10, false));
    let input = io.new_input(&odd).unwrap();
    assert_eq!(input.read().await.unwrap().as_ref(), b"0123456789");

    let mut listed = io.list_status(root).await.unwrap();
    listed.sort_by(|a, b| a.path.cmp(&b.path));
    let listed: Vec<_> = listed
        .iter()
        .map(|s| (s.path.trim_end_matches('/').to_owned(), s.is_dir))
        .collect();
    let folder = |name: &str| (format!("{root}/{name}"), true);
    assert_eq!(listed, [folder("k=a%2Fb #1"), folder("schema")]);

    io.delete_file(&odd).await.unwrap();
    assert!(!io.exists(&odd).await.unwrap());
    io.delete_dir(&format!("{root}/schema")).await.unwrap();
    assert!(!io.exists(&format!("{root}/schema/schema-0")).await.unwrap());
}

#[tokio::test]
async fn files_round_trip_in_memory() {
    let (_sched, io) = files(Arc::new(InMemory::new()), "/wh");
    round_trip(&io, "/wh").await;
}

#[tokio::test]
async fn files_round_trip_in_a_local_folder() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let root = root.to_str().unwrap();
    let (_sched, io) = files(Arc::new(LocalFileSystem::new()), root);
    round_trip(&io, root).await;
}

#[tokio::test]
async fn a_folder_made_by_the_query_exists_for_it() {
    let (_sched, io) = files(Arc::new(InMemory::new()), "/wh");
    assert!(!io.exists_dir("/wh/db.db").await.unwrap());
    io.mkdirs("/wh/db.db").await.unwrap();
    assert!(io.exists_dir("/wh/db.db").await.unwrap());
}

#[tokio::test]
async fn a_large_file_is_read_whole() {
    let (_sched, io) = files(Arc::new(InMemory::new()), "/wh");
    let bytes: Vec<u8> = (0..40_000_000_u32).map(|i| i.to_le_bytes()[1]).collect();
    let bytes = Bytes::from(bytes);
    let output = io.new_output("/wh/big").unwrap();
    output.write(bytes.clone()).await.unwrap();
    let read = io.new_input("/wh/big").unwrap().read().await.unwrap();
    assert!(read == bytes);
}

#[tokio::test]
async fn paths_outside_the_warehouse_are_refused_by_class() {
    let (_sched, io) = files(Arc::new(InMemory::new()), "/wh");
    put(&io, "/shared/x", b"1").await;
    let read = io.new_input("/etc/passwd").unwrap().read().await;
    let error = from_paimon(&read.unwrap_err(), "t");
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivInsufficientPermissions
    );
    let up = io.new_input("/wh/../etc/passwd").unwrap().read().await;
    assert!(up.is_err());
}

#[tokio::test]
async fn a_store_that_is_not_ours_is_refused() {
    let (_sched, io) = files(Arc::new(InMemory::new()), "/wh");
    let refused = match io.new_input("oss://bucket/t") {
        Ok(input) => input.read().await.unwrap_err(),
        Err(error) => error,
    };
    let error = from_paimon(&refused, "t");
    assert_eq!(
        error.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    assert!(
        error
            .to_string()
            .contains("not in a store this engine reads"),
        "{error}"
    );
}
