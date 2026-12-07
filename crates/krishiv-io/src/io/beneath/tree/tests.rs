// SPDX-License-Identifier: Apache-2.0
//! `list_tree`, `remove_empty_dir` and `remove_file` against a real tree:
//! directories listed with their mtimes, links never followed, removals
//! counted as Hadoop's local `delete` counts them, nothing touched outside
//! the anchor; with `openat2` and with the component walk.

use std::os::unix::fs::symlink;
use std::path::PathBuf;

use object_store::path::Path;

use super::super::BeneathStore;
use super::TreeEntryKind;

struct Fixture {
    _tmp: tempfile::TempDir,
    /// `<tmp>/root/a`: the table directory `t` lives here.
    a: PathBuf,
    outside: PathBuf,
}

fn fixture() -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let a = base.join("root/a");
    let outside = base.join("outside");
    std::fs::create_dir_all(a.join("t")).unwrap();
    std::fs::create_dir_all(outside.join("inner")).unwrap();
    std::fs::write(outside.join("keep"), b"outside").unwrap();
    Fixture {
        _tmp: tmp,
        a,
        outside,
    }
}

fn store(f: &Fixture, components: bool) -> BeneathStore {
    let target = f.a.join("t");
    if components {
        BeneathStore::anchor_components(&target).unwrap()
    } else {
        BeneathStore::anchor(&target).unwrap()
    }
}

/// The object path of `rel` below `<root>/a`.
fn obj(f: &Fixture, rel: &str) -> Path {
    let joined = format!("{}/{rel}", f.a.display());
    Path::parse(joined.trim_start_matches('/')).unwrap()
}

/// `(path below <root>/a, kind)` sorted.
async fn tree(s: &BeneathStore, f: &Fixture, rel: &str) -> Vec<(String, TreeEntryKind)> {
    let mut out: Vec<_> = s
        .list_tree(&obj(f, rel))
        .await
        .unwrap()
        .into_iter()
        .map(|e| {
            let p = e.meta.location.to_string();
            (p.rsplit_once("root/a/").unwrap().1.to_owned(), e.kind)
        })
        .collect();
    out.sort_by(|x, y| x.0.cmp(&y.0));
    out
}

#[tokio::test]
async fn the_tree_lists_directories_and_files_and_follows_no_link() {
    use TreeEntryKind::{Directory as D, File as F};
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let t = f.a.join("t");
        std::fs::create_dir_all(t.join("p=1/empty")).unwrap();
        std::fs::write(t.join("p=1/part-0"), b"abc").unwrap();
        std::fs::write(t.join("top"), b"1").unwrap();
        std::fs::write(t.join(".top#7"), b"staging").unwrap();
        symlink(&f.outside, t.join("dirlink")).unwrap();
        symlink(f.outside.join("keep"), t.join("p=1/filelink")).unwrap();

        assert_eq!(
            tree(&s, &f, "t").await,
            [
                ("t/dirlink".to_owned(), F),
                ("t/p=1".to_owned(), D),
                ("t/p=1/empty".to_owned(), D),
                ("t/p=1/filelink".to_owned(), F),
                ("t/p=1/part-0".to_owned(), F),
                ("t/top".to_owned(), F),
            ]
        );
        // Sizes: a file its own, a directory 0; mtimes those of `lstat`.
        let all = s.list_tree(&obj(&f, "t")).await.unwrap();
        let part = all
            .iter()
            .find(|e| e.meta.location.as_ref().ends_with("p=1/part-0"))
            .unwrap();
        assert_eq!((part.meta.size, part.is_dir()), (3, false));
        let dir = all
            .iter()
            .find(|e| e.meta.location.as_ref().ends_with("t/p=1"))
            .unwrap();
        assert_eq!(dir.meta.size, 0);
        assert!(dir.is_dir());
        let want = std::fs::symlink_metadata(t.join("p=1"))
            .unwrap()
            .modified()
            .unwrap();
        assert_eq!(
            std::time::SystemTime::from(dir.last_modified()),
            want,
            "a directory's mtime is its own"
        );

        // The store's own listing still lists files only.
        let files: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(
            object_store::ObjectStore::list(&s, Some(&obj(&f, "t"))),
        )
        .await
        .unwrap();
        assert_eq!(files.len(), 4);

        // A missing prefix or a file in its place lists nothing; a link
        // as the prefix is refused.
        assert!(tree(&s, &f, "t/none").await.is_empty());
        assert!(tree(&s, &f, "t/top").await.is_empty());
        let e = s.list_tree(&obj(&f, "t/dirlink")).await.unwrap_err();
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "{e:?}"
        );
        // Outside the anchor.
        let e = s
            .list_tree(
                &Path::parse(f.outside.display().to_string().trim_start_matches('/')).unwrap(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "{e:?}"
        );
    }
}

#[tokio::test]
async fn an_empty_directory_goes_and_others_are_not_deleted() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let t = f.a.join("t");
        std::fs::create_dir_all(t.join("x/y")).unwrap();
        std::fs::write(t.join("file"), b"1").unwrap();

        // Not empty.
        assert!(!s.remove_empty_dir(&obj(&f, "t/x")).await.unwrap());
        assert!(t.join("x").is_dir());
        // Empty: removed, and gone the second time.
        assert!(s.remove_empty_dir(&obj(&f, "t/x/y")).await.unwrap());
        assert!(!t.join("x/y").exists());
        assert!(!s.remove_empty_dir(&obj(&f, "t/x/y")).await.unwrap());
        // Now empty itself.
        assert!(s.remove_empty_dir(&obj(&f, "t/x")).await.unwrap());
        // Missing parent.
        assert!(!s.remove_empty_dir(&obj(&f, "t/x/y")).await.unwrap());
        // A file where the directory was is left alone.
        assert!(!s.remove_empty_dir(&obj(&f, "t/file")).await.unwrap());
        assert!(t.join("file").is_file());
    }
}

#[tokio::test]
async fn a_link_in_place_of_a_directory_is_never_removed_nor_its_target() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let t = f.a.join("t");
        // An empty outside directory behind a link at the name.
        std::fs::create_dir_all(f.outside.join("empty")).unwrap();
        symlink(f.outside.join("empty"), t.join("d")).unwrap();
        assert!(!s.remove_empty_dir(&obj(&f, "t/d")).await.unwrap());
        assert!(std::fs::symlink_metadata(t.join("d")).unwrap().is_symlink());
        assert!(f.outside.join("empty").is_dir());

        // A link on the way to the parent is a violation, not "missing".
        symlink(&f.outside, t.join("via")).unwrap();
        let e = s
            .remove_empty_dir(&obj(&f, "t/via/empty"))
            .await
            .unwrap_err();
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "{e:?}"
        );
        let e = s.remove_file(&obj(&f, "t/via/keep")).await.unwrap_err();
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "{e:?}"
        );
        assert!(f.outside.join("empty").is_dir());
        assert!(f.outside.join("keep").is_file());

        // The anchor itself and paths outside it are refused.
        let anchor = Path::parse(f.a.display().to_string().trim_start_matches('/')).unwrap();
        assert!(matches!(
            s.remove_empty_dir(&anchor).await.unwrap_err(),
            object_store::Error::PermissionDenied { .. }
        ));
        let out = Path::parse(
            f.outside
                .join("inner")
                .display()
                .to_string()
                .trim_start_matches('/'),
        )
        .unwrap();
        assert!(matches!(
            s.remove_empty_dir(&out).await.unwrap_err(),
            object_store::Error::PermissionDenied { .. }
        ));
        assert!(f.outside.join("inner").is_dir());
    }
}

#[tokio::test]
async fn a_file_removal_counts_only_what_it_removed() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let t = f.a.join("t");
        std::fs::create_dir_all(t.join("d")).unwrap();
        std::fs::write(t.join("d/part"), b"1").unwrap();
        symlink(f.outside.join("keep"), t.join("lnk")).unwrap();

        assert!(s.remove_file(&obj(&f, "t/d/part")).await.unwrap());
        // Already gone (a concurrent VACUUM): not counted.
        assert!(!s.remove_file(&obj(&f, "t/d/part")).await.unwrap());
        assert!(!s.remove_file(&obj(&f, "t/nodir/part")).await.unwrap());
        // A link goes itself; its target stays.
        assert!(s.remove_file(&obj(&f, "t/lnk")).await.unwrap());
        assert!(std::fs::symlink_metadata(t.join("lnk")).is_err());
        assert!(f.outside.join("keep").is_file());
        // A directory is never removed as a file.
        assert!(s.remove_file(&obj(&f, "t/d")).await.is_err());
        assert!(t.join("d").is_dir());
    }
}
