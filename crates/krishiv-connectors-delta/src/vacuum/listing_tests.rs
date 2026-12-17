// SPDX-License-Identifier: Apache-2.0
//! The listing adapters: object-store listings with their parent prefixes as directories,
//! entries outside the root dropped; a real local tree (directories with times, a link listed as
//! a file and never followed, a hidden directory) and the delete set of both forms.

use chrono::{TimeZone, Utc};
use object_store::ObjectMeta;
use object_store::path::Path;

use super::*;

fn obj(location: &str, ms: i64, size: u64) -> ObjectMeta {
    ObjectMeta {
        location: Path::from(location),
        last_modified: Utc.timestamp_millis_opt(ms).single().unwrap_or_default(),
        size,
        e_tag: None,
        version: None,
    }
}

fn sorted(entries: &[ListedEntry]) -> Vec<(String, bool)> {
    let mut out: Vec<_> = entries
        .iter()
        .map(|e| (e.path.to_string(), e.is_dir))
        .collect();
    out.sort();
    out
}

#[test]
fn below_is_strictly_under_the_root() {
    let root = Path::from("bucket/t");
    assert_eq!(
        below(&root, &Path::from("bucket/t/a/b")),
        Some(Path::from("a/b"))
    );
    assert_eq!(below(&root, &Path::from("bucket/t")), None);
    assert_eq!(below(&root, &Path::from("bucket/tt/a")), None);
    assert_eq!(below(&root, &Path::from("bucket/x")), None);
}

#[test]
fn object_listings_report_parent_prefixes_as_directories() {
    let root = Path::from("bucket/t");
    let listed = from_objects(
        &root,
        vec![
            obj("bucket/t/p=1/q=2/a.parquet", 5, 10),
            obj("bucket/t/p=1/b.parquet", 6, 20),
            obj("bucket/t/c.parquet", 7, 30),
            obj("bucket/t/_delta_log/00000000000000000000.json", 8, 40),
            obj("bucket/other/d.parquet", 9, 50),
        ],
    );
    assert_eq!(
        sorted(&listed),
        vec![
            ("_delta_log".into(), true),
            ("_delta_log/00000000000000000000.json".into(), false),
            ("c.parquet".into(), false),
            ("p=1".into(), true),
            ("p=1/b.parquet".into(), false),
            ("p=1/q=2".into(), true),
            ("p=1/q=2/a.parquet".into(), false),
        ]
    );
    let a = listed
        .iter()
        .find(|e| e.path.as_ref() == "p=1/q=2/a.parquet")
        .map(|e| (e.modified_ms, e.size));
    assert_eq!(a, Some((5, 10)));
    assert!(
        listed
            .iter()
            .filter(|e| e.is_dir)
            .all(|e| e.size == 0 && e.modified_ms == 0)
    );

    // An old file in `p=1/q=2` keeps both prefixes (count 2); `p=1` stays too.
    let set = delete_set(listed, &HiddenNames::default(), 100, &ValidSet::default());
    let names: Vec<_> = set.entries.iter().map(|e| e.path.to_string()).collect();
    assert_eq!(
        names,
        vec!["c.parquet", "p=1/b.parquet", "p=1/q=2/a.parquet"]
    );
    // `p=1`, `p=1/q=2` (the hidden `_delta_log` is no candidate) and the root.
    assert_eq!(set.directories, 3);
}

#[cfg(unix)]
mod local {
    use std::os::unix::fs::symlink;
    use std::time::{Duration, SystemTime};

    use super::*;

    fn age(path: &std::path::Path, secs_ago: u64) {
        let t = SystemTime::now() - Duration::from_secs(secs_ago);
        let f = std::fs::File::options()
            .write(true)
            .open(path)
            .or_else(|_| std::fs::File::open(path))
            .unwrap();
        f.set_modified(t).unwrap();
    }

    #[tokio::test]
    async fn a_local_tree_lists_directories_and_links_as_files() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let t = base.join("t");
        let outside = base.join("outside");
        std::fs::create_dir_all(t.join("_delta_log")).unwrap();
        std::fs::create_dir_all(t.join("p=1/q=2")).unwrap();
        std::fs::create_dir_all(t.join("empty/inner")).unwrap();
        std::fs::create_dir_all(outside.join("deep")).unwrap();
        std::fs::write(outside.join("deep/keep"), b"x").unwrap();
        std::fs::write(t.join("_delta_log/00000000000000000000.json"), b"{}").unwrap();
        std::fs::write(t.join("p=1/q=2/old.parquet"), b"0123").unwrap();
        std::fs::write(t.join("live.parquet"), b"01").unwrap();
        symlink(&outside, t.join("link")).unwrap();
        age(&t.join("p=1/q=2/old.parquet"), 3_600);
        age(&t.join("live.parquet"), 3_600);

        let listing = list_local(&t).await.unwrap();
        assert_eq!(
            sorted(&listing.entries),
            vec![
                ("_delta_log".into(), true),
                ("_delta_log/00000000000000000000.json".into(), false),
                ("empty".into(), true),
                ("empty/inner".into(), true),
                ("link".into(), false),
                ("live.parquet".into(), false),
                ("p=1".into(), true),
                ("p=1/q=2".into(), true),
                ("p=1/q=2/old.parquet".into(), false),
            ]
        );
        let old = listing
            .entries
            .iter()
            .find(|e| e.path.as_ref() == "p=1/q=2/old.parquet")
            .unwrap();
        assert_eq!(old.size, 4);

        let cut = Utc::now().timestamp_millis() - 60_000;
        let mut valid = ValidSet::default();
        valid.insert_file(Path::from("live.parquet"));
        let set = delete_set(listing.entries, &HiddenNames::default(), cut, &valid);
        let got: Vec<_> = set
            .entries
            .iter()
            .map(|e| (e.path.to_string(), e.is_dir))
            .collect();
        // The new link is no candidate; `empty/inner` goes before `empty`; `p=1` and `p=1/q=2`
        // hold the old file, so they stay this run.
        assert_eq!(
            got,
            vec![
                ("p=1/q=2/old.parquet".into(), false),
                ("empty/inner".into(), true),
                ("empty".into(), true),
            ]
        );
        assert_eq!(set.size, 4);
        // `empty`, `empty/inner`, `p=1`, `p=1/q=2` and the root.
        assert_eq!(set.directories, 5);

        // The store is anchored at the root: its removals land there.
        let old = Path::parse(format!("{}/p=1/q=2/old.parquet", listing.root)).unwrap();
        assert!(listing.store.remove_file(&old).await.unwrap());
        assert!(!t.join("p=1/q=2/old.parquet").exists());
        assert!(outside.join("deep/keep").exists());
    }

    #[tokio::test]
    async fn a_missing_root_lists_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let listing = list_local(&base.join("gone")).await.unwrap();
        assert!(listing.entries.is_empty());
    }

    #[tokio::test]
    async fn a_root_that_is_a_link_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(base.join("real")).unwrap();
        symlink(base.join("real"), base.join("t")).unwrap();
        let err = list_local(&base.join("t")).await.unwrap_err();
        assert_eq!(
            err.error_class(),
            krishiv_common::error::ErrorClass::KrishivObjectStoreRequestFailed
        );
    }
}

#[test]
fn a_directory_marker_object_gives_way_to_its_prefix() {
    let listed = from_objects(
        &Path::from("t"),
        vec![
            // `t/p=a/` as an object path: the slash is gone.
            obj("t/p=a", 9, 0),
            obj("t/p=a/x.parquet", 5, 10),
            // Not markers: an empty file, and a file with bytes beside a prefix of its name.
            obj("t/empty.parquet", 5, 0),
            obj("t/p=b", 9, 3),
            obj("t/p=b/y.parquet", 5, 10),
        ],
    );
    assert_eq!(
        sorted(&listed),
        vec![
            ("empty.parquet".into(), false),
            ("p=a".into(), true),
            ("p=a/x.parquet".into(), false),
            ("p=b".into(), false),
            ("p=b".into(), true),
            ("p=b/y.parquet".into(), false),
        ]
    );
}
