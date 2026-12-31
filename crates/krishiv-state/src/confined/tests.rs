// SPDX-License-Identifier: Apache-2.0
use futures::stream::TryStreamExt as _;
use object_store::ObjectStoreExt as _;
use object_store::memory::InMemory;

use super::*;

/// Every object of the raw store the tests start with: two below `cp/state`, the others around it.
const OBJECTS: [&str; 6] = [
    "cp/state/1/a",
    "cp/state/1/b",
    "cp/state2/a",
    "cp/checkpoints/a",
    "state/a",
    "a",
];

async fn raw() -> Arc<InMemory> {
    let raw = Arc::new(InMemory::new());
    for name in OBJECTS {
        raw.put(&Path::from(name), name.into())
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    raw
}

/// The same directory of `raw`, named from the store's root and from the checkpoint directory.
fn views(raw: &Arc<InMemory>) -> [(Confined, &'static str); 2] {
    let store = || Arc::<InMemory>::clone(raw) as Arc<dyn ObjectStore>;
    [
        (
            Confined::new(store(), Path::default(), Path::from("cp/state")),
            "cp/",
        ),
        (
            Confined::new(store(), Path::from("cp"), Path::from("state")),
            "",
        ),
    ]
}

async fn names(store: &dyn ObjectStore) -> Vec<String> {
    let mut names: Vec<_> = store
        .list(None)
        .map_ok(|o| o.location.to_string())
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    names.sort();
    names
}

fn refused<T>(what: &str, result: Result<T>) {
    match result {
        Err(e) => assert!(is_outside(&e), "{what}: {e}"),
        Ok(_) => panic!("{what} was let through"),
    }
}

#[tokio::test]
async fn a_name_below_the_directory_is_read_and_written_under_its_own_name() {
    for (store, at) in views(&raw().await) {
        let name = |rel: &str| Path::from(format!("{at}state/{rel}"));
        let got = store
            .get(&name("1/a"))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(got.meta.location, name("1/a"));
        assert_eq!(got.bytes().await.unwrap_or_default(), "cp/state/1/a");
        let ranges = store.get_ranges(&name("1/a"), &[0..2, 3..8]).await;
        assert_eq!(ranges.unwrap_or_default(), ["cp", "state"]);

        store
            .put(&name("2/c"), "c".into())
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        store
            .copy(&name("2/c"), &name("2/d"))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        store
            .rename(&name("2/d"), &name("2/e"))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let mut upload = store
            .put_multipart(&name("2/f"))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        upload
            .put_part("f".into())
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        upload.complete().await.unwrap_or_else(|e| panic!("{e}"));

        let listed = |found: Vec<ObjectMeta>| {
            let mut found: Vec<_> = found.into_iter().map(|o| o.location).collect();
            found.sort();
            found
        };
        let dir = name("2");
        let found: Vec<_> = store
            .list(Some(&dir))
            .try_collect()
            .await
            .unwrap_or_default();
        assert_eq!(listed(found), [name("2/c"), name("2/e"), name("2/f")]);
        let found: Vec<_> = store
            .list_with_offset(Some(&dir), &name("2/c"))
            .try_collect()
            .await
            .unwrap_or_default();
        assert_eq!(listed(found), [name("2/e"), name("2/f")]);
        let top = Path::from(format!("{at}state"));
        let found = store
            .list_with_delimiter(Some(&top))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(found.common_prefixes, [name("1"), name("2")]);
        assert!(found.objects.is_empty());

        let gone: Vec<_> = store
            .delete_stream(stream::iter(["2/c", "2/e", "2/f"].map(|n| Ok(name(n)))).boxed())
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(gone, [name("2/c"), name("2/e"), name("2/f")]);
    }
}

#[tokio::test]
async fn a_name_outside_the_directory_never_reaches_the_store() {
    let raw = raw().await;
    let before = names(&*raw).await;
    for (store, at) in views(&raw) {
        let inside = Path::from(format!("{at}state/1/a"));
        let mut outside = vec![
            Path::default(),
            Path::from("a"),
            // The directory itself is not an object, and a longer name is another directory.
            Path::from(format!("{at}state")),
            Path::from(format!("{at}state2/a")),
            Path::from(format!("{at}checkpoints/a")),
            // Dots are part of the name, not a way up.
            Path::from(format!("{at}state2/../state/1/a")),
        ];
        // The other view's name of an object that is there.
        outside.push(Path::from(if at.is_empty() {
            "cp/state/1/a"
        } else {
            "state/a"
        }));
        for path in &outside {
            let what = format!("{path:?} in {store}");
            refused(&what, store.get(path).await);
            refused(&what, store.head(path).await);
            refused(&what, store.get_ranges(path, &[0..1, 1..2]).await);
            refused(&what, store.put(path, "x".into()).await);
            refused(&what, store.put_multipart(path).await);
            refused(&what, store.delete(path).await);
            refused(&what, store.copy(path, &inside).await);
            refused(&what, store.copy(&inside, path).await);
            refused(&what, store.rename(path, &inside).await);
            refused(&what, store.rename(&inside, path).await);
        }
        let dirs = [
            None,
            Some(Path::default()),
            Some(Path::from(format!("{at}state2"))),
            Some(Path::from(format!("{at}checkpoints"))),
        ];
        for dir in &dirs {
            let (what, dir) = (format!("{dir:?} in {store}"), dir.as_ref());
            refused(&what, store.list_with_delimiter(dir).await);
            refused(&what, store.list(dir).try_collect::<Vec<_>>().await);
            let after = store.list_with_offset(dir, &inside);
            refused(&what, after.try_collect::<Vec<_>>().await);
        }
    }
    assert_eq!(names(&*raw).await, before);
}

#[tokio::test]
async fn one_refused_name_does_not_stop_the_other_deletes() {
    let raw = raw().await;
    let [_, (store, _)] = views(&raw);
    let paths = ["state/1/a", "checkpoints/a", "state/1/b"].map(|p| Ok(Path::from(p)));
    let results: Vec<_> = store
        .delete_stream(stream::iter(paths).boxed())
        .collect()
        .await;
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 2);
    assert_eq!(
        names(&*raw).await,
        ["a", "cp/checkpoints/a", "cp/state2/a", "state/a"]
    );
}

fn failed(kind: io::ErrorKind) -> Error {
    Error::Generic {
        store: "test",
        source: Box::new(Error::Generic {
            store: "inner",
            source: Box::new(io::Error::from(kind)),
        }),
    }
}

#[test]
fn a_full_disk_is_found_below_the_wrapping_errors() {
    assert!(no_space(&failed(io::ErrorKind::StorageFull)));
    assert!(no_space(&failed(io::ErrorKind::QuotaExceeded)));
    assert!(!no_space(&failed(io::ErrorKind::PermissionDenied)));
}

#[test]
fn a_full_disk_is_reported_at_once_and_then_once_a_minute() {
    let full = FullDisk::default();
    let start = Instant::now();
    let due: Vec<_> = [0, 1, 59, 60, 61, 119, 120]
        .into_iter()
        .filter(|s| full.due(start + Duration::from_secs(*s)))
        .collect();
    assert_eq!(due, [0, 60, 120]);
}
