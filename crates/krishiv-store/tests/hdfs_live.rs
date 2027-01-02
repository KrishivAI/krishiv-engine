// SPDX-License-Identifier: Apache-2.0
//! The HDFS store against a real cluster (feature `hdfs`).
//!
//! `KRISHIV_TEST_HDFS_URL=hdfs://127.0.0.1:9000`, whose datanodes this host reaches. More settings, such as a
//! Kerberos login: `KRISHIV_TEST_HDFS_SETTINGS=key=value;key=value` (without `fs.hdfs.user` when set). Everything is
//! written under a `/krishiv-test-…` directory of this run, which the test removes, also when it fails.
#![cfg(feature = "hdfs")]
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures::{FutureExt, StreamExt, TryStreamExt};
use krishiv_store::{HDFS_USER, StoreRegistry};
use object_store::path::Path;
use object_store::{Error, ObjectStore, ObjectStoreExt, PutMode, PutPayload};

async fn names(store: &dyn ObjectStore, prefix: &Path) -> Vec<String> {
    let mut found: Vec<String> = store
        .list(Some(prefix))
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .unwrap();
    found.sort();
    found
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs an HDFS cluster (KRISHIV_TEST_HDFS_URL): --run-ignored only"]
async fn reads_writes_lists_and_renames() {
    let url = std::env::var("KRISHIV_TEST_HDFS_URL").expect("KRISHIV_TEST_HDFS_URL");
    let settings = match std::env::var("KRISHIV_TEST_HDFS_SETTINGS") {
        Ok(text) => text
            .split(';')
            .map(|pair| pair.split_once('=').unwrap())
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect(),
        Err(_) => BTreeMap::from([(HDFS_USER.to_owned(), "root".to_owned())]),
    };
    let store = StoreRegistry::new(Arc::new(settings))
        .with_local_hdfs()
        .open(&url)
        .unwrap()
        .store;
    // A name of this run: a process id repeats, and an earlier run may have left files.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let root = Path::from(format!(
        "krishiv-test-{}-{}",
        std::process::id(),
        now.as_nanos()
    ));
    let run = AssertUnwindSafe(scenario(Arc::clone(&store), root.clone()));
    let result = run.catch_unwind().await;
    let removed = remove(&*store, &root).await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    // After a passing run everything is there, so every deletion succeeds.
    removed.unwrap();
}

/// Removes what the run left under `root`: every deletion is tried, and the first failure is
/// returned.
async fn remove(store: &dyn ObjectStore, root: &Path) -> object_store::Result<()> {
    let mut result = Ok(());
    let left: Vec<_> = store.list(Some(root)).collect().await;
    for meta in left {
        let deleted = match meta {
            Ok(meta) => store.delete(&meta.location).await,
            Err(e) => Err(e),
        };
        result = result.and(deleted);
    }
    // Deepest first: a directory is deleted only when empty.
    for dir in ["x/y", "x", "dir"] {
        result = result.and(store.delete(&Path::from(format!("{root}/{dir}"))).await);
    }
    result.and(store.delete(root).await)
}

async fn scenario(store: Arc<dyn ObjectStore>, root: Path) {
    let at = |name: &str| Path::parse(format!("{root}/{name}")).unwrap();

    // Put, replace, create-only.
    store.put(&at("a b%20c"), "first".into()).await.unwrap();
    store.put(&at("a b%20c"), "second".into()).await.unwrap();
    let conflict = store
        .put_opts(&at("a b%20c"), "third".into(), PutMode::Create.into())
        .await;
    assert!(
        matches!(conflict, Err(Error::AlreadyExists { .. })),
        "{conflict:?}"
    );
    store
        .put_opts(&at("new"), PutPayload::new(), PutMode::Create.into())
        .await
        .unwrap();
    let read = store
        .get(&at("a b%20c"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(read, "second");
    let empty = store.get(&at("new")).await.unwrap().bytes().await.unwrap();
    assert!(empty.is_empty());

    // Of many writers that create one name, exactly one wins, and its bytes are there.
    let writers = (0..8).map(|i| {
        let (store, path) = (Arc::clone(&store), at("race"));
        async move {
            store
                .put_opts(&path, format!("writer {i}").into(), PutMode::Create.into())
                .await
                .is_ok()
        }
    });
    let won = futures::future::join_all(writers).await;
    assert_eq!(won.iter().filter(|w| **w).count(), 1);
    let winner = won.iter().position(|w| *w).unwrap();
    let kept = store.get(&at("race")).await.unwrap().bytes().await.unwrap();
    assert_eq!(kept, format!("writer {winner}"));

    // A multipart upload is in call order whatever order its parts are awaited in, spans
    // HDFS packets, and shows nothing before it completes.
    let part = |byte: u8| vec![byte; 3 << 20];
    let mut upload = store.put_multipart(&at("dir/big")).await.unwrap();
    let first = upload.put_part(part(1).into());
    let second = upload.put_part(part(2).into());
    let (second, first) = tokio::join!(second, first);
    first.unwrap();
    second.unwrap();
    assert!(names(&*store, &at("dir")).await.is_empty());
    upload.complete().await.unwrap();
    let size = 6 << 20;
    assert_eq!(store.head(&at("dir/big")).await.unwrap().size, size);
    let whole = [part(1), part(2)].concat();
    let bytes = store
        .get(&at("dir/big"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(bytes[..] == whole[..], "the parts are not in call order");
    // A range that starts inside the file and crosses the parts.
    let middle = (3 << 20) - 1..(3 << 20) + 1;
    let bytes = store.get_range(&at("dir/big"), middle).await.unwrap();
    assert_eq!(&bytes[..], [1, 2]);
    assert!(
        store
            .get_range(&at("dir/big"), size..size + 1)
            .await
            .is_err()
    );

    let mut aborted = store.put_multipart(&at("dir/none")).await.unwrap();
    aborted.put_part("x".into()).await.unwrap();
    aborted.abort().await.unwrap();

    // Listings: no directories as objects, no temporary files, an unknown prefix is empty.
    assert_eq!(
        names(&*store, &at("dir")).await,
        [at("dir/big").to_string()]
    );
    assert!(names(&*store, &at("dir/big")).await.is_empty());
    assert!(names(&*store, &at("nowhere")).await.is_empty());
    // A directory is no object, and says that it is one; a missing path does not.
    for (path, directory) in [("dir", true), ("nowhere", false)] {
        let error = store.head(&at(path)).await.unwrap_err();
        let object_store::Error::NotFound { source, .. } = error else {
            panic!("{error}");
        };
        assert_eq!(
            source.is::<krishiv_store::IsDirectory>(),
            directory,
            "{path}"
        );
    }
    let level = store.list_with_delimiter(Some(&root)).await.unwrap();
    assert_eq!(level.common_prefixes, [at("dir")]);
    assert_eq!(level.objects.len(), 3);

    // Rename into a new directory; copy; a missing source; delete.
    store.rename(&at("race"), &at("x/y/moved")).await.unwrap();
    let onto = store
        .rename_if_not_exists(&at("new"), &at("x/y/moved"))
        .await;
    assert!(matches!(onto, Err(Error::AlreadyExists { .. })), "{onto:?}");
    store.copy(&at("x/y/moved"), &at("copied")).await.unwrap();
    for gone in [
        store.head(&at("race")).await.map(|_| ()),
        store.delete(&at("race")).await,
    ] {
        assert!(matches!(gone, Err(Error::NotFound { .. })), "{gone:?}");
    }

    let all = names(&*store, &root).await;
    assert_eq!(
        all,
        ["a b%20c", "copied", "dir/big", "new", "x/y/moved"].map(|name| at(name).to_string())
    );
    let copied = store
        .get(&at("copied"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(copied, format!("writer {winner}"));
}
