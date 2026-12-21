// SPDX-License-Identifier: Apache-2.0
//! The file-system catalog's layout against directories made here the way Spark's `HadoopCatalog` leaves them:
//! listings, the version a table is at (hint, stale hint, no hint), the commit (no-replace, two writers, racing
//! threads), an object-store warehouse refused for writes, and links out of the allowed folders.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use krishiv_common::error::KrishivError;

use super::HadoopWarehouse;
use crate::location::{LocationPolicy, LocationRule, ServerLocations};

fn ns(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|p| (*p).to_owned()).collect()
}

fn class(e: &KrishivError) -> &'static str {
    e.error_class().name()
}

/// Every absolute local path passes (an embedded catalog).
#[derive(Debug)]
struct AnyLocal;

impl LocationPolicy for AnyLocal {
    fn check(&self, location: &str) -> Result<(), LocationRule> {
        if location.starts_with("file:///") {
            Ok(())
        } else {
            Err(LocationRule::SchemeNotAllowed)
        }
    }
}

fn open(root: &Path) -> HadoopWarehouse {
    HadoopWarehouse::new("lake", root.to_str().unwrap(), Arc::new(AnyLocal)).unwrap()
}

/// `root/<ns>/<t>/metadata` with `v1..=vN.metadata.json` and the hint at `hint` (none when `None`).
fn table(
    root: &Path,
    namespace: &[&str],
    name: &str,
    versions: u64,
    hint: Option<&str>,
) -> PathBuf {
    let mut dir = root.to_path_buf();
    for level in namespace {
        dir.push(level);
    }
    let meta = dir.join(name).join("metadata");
    std::fs::create_dir_all(&meta).unwrap();
    for v in 1..=versions {
        std::fs::write(
            meta.join(format!("v{v}.metadata.json")),
            format!("{{\"v\":{v}}}"),
        )
        .unwrap();
    }
    if let Some(h) = hint {
        std::fs::write(meta.join("version-hint.text"), h).unwrap();
    }
    meta
}

fn canonical_tempdir() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = std::fs::canonicalize(dir.path()).unwrap();
    (dir, path)
}

#[test]
fn listings_follow_the_directories() {
    let (_d, root) = canonical_tempdir();
    table(&root, &["db"], "t", 1, Some("1"));
    table(&root, &["db"], "u", 1, Some("1"));
    table(&root, &["db", "inner"], "x", 1, Some("1"));
    std::fs::create_dir_all(root.join("empty")).unwrap();
    // A directory without metadata files is a namespace, not a table; a plain file is neither.
    std::fs::create_dir_all(root.join("db").join("not_a_table").join("metadata")).unwrap();
    std::fs::write(root.join("db").join("file.txt"), "x").unwrap();
    let w = open(&root);
    assert_eq!(
        w.list_namespaces(&[]).unwrap(),
        Some(vec![ns(&["db"]), ns(&["empty"])])
    );
    assert_eq!(
        w.list_namespaces(&ns(&["db"])).unwrap(),
        Some(vec![ns(&["db", "inner"]), ns(&["db", "not_a_table"])])
    );
    assert_eq!(
        w.list_tables(&ns(&["db"])).unwrap(),
        Some(vec!["t".to_owned(), "u".to_owned()])
    );
    assert_eq!(w.list_tables(&ns(&["empty"])).unwrap(), Some(Vec::new()));
    // A missing namespace, a table named as a namespace and names that are no directory are not there.
    for missing in [
        ns(&["nope"]),
        ns(&["db", "t"]),
        ns(&[".."]),
        ns(&["db/inner"]),
        ns(&[""]),
    ] {
        assert_eq!(w.list_tables(&missing).unwrap(), None, "{missing:?}");
        assert_eq!(w.list_namespaces(&missing).unwrap(), None, "{missing:?}");
    }
}

#[test]
fn a_table_is_at_the_version_its_hint_names_or_a_later_one() {
    let (_d, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 2, Some("2"));
    let w = open(&root);
    let at = |w: &HadoopWarehouse| w.current(&ns(&["db"]), "t").unwrap().unwrap();
    assert_eq!(at(&w).version, 2);
    assert_eq!(at(&w).path, meta.join("v2.metadata.json"));
    // A stale hint (a writer died between its commit and the hint): the later files are found, as Java does.
    std::fs::write(meta.join("v3.metadata.json"), "{}").unwrap();
    assert_eq!(at(&w).version, 3);
    // No hint, or one that is not a number: the highest version in the directory.
    std::fs::remove_file(meta.join("version-hint.text")).unwrap();
    assert_eq!(at(&w).version, 3);
    std::fs::write(meta.join("version-hint.text"), "garbage").unwrap();
    assert_eq!(at(&w).version, 3);
    // A hint with a newline, as some writers leave it.
    std::fs::write(meta.join("version-hint.text"), "3\n").unwrap();
    assert_eq!(at(&w).version, 3);
    // Missing tables.
    assert!(w.current(&ns(&["db"]), "nope").unwrap().is_none());
    assert!(w.current(&ns(&["nope"]), "t").unwrap().is_none());
    assert!(w.current(&[], "t").unwrap().is_none());
    assert!(w.current(&ns(&["db"]), "..").unwrap().is_none());
}

#[test]
fn a_hint_naming_a_missing_file_is_a_catalog_failure_and_no_versions_is_no_table() {
    let (_d, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 0, Some("4"));
    // Java's TABLE_FILTER: any `*.metadata.json` makes the directory a table.
    std::fs::write(meta.join("00000-x.metadata.json"), "{}").unwrap();
    let w = open(&root);
    let e = w.current(&ns(&["db"]), "t").unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE", "{e}");
    std::fs::remove_file(meta.join("version-hint.text")).unwrap();
    assert!(w.current(&ns(&["db"]), "t").unwrap().is_none());
    assert_eq!(
        w.list_tables(&ns(&["db"])).unwrap(),
        Some(vec!["t".to_owned()])
    );
}

#[test]
fn a_commit_writes_the_next_version_once_and_moves_the_hint() {
    let (_d, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 1, Some("1"));
    let w = open(&root);
    assert_eq!(
        w.commit(&ns(&["db"]), "t", 1, b"{\"v\":2}", Some(7))
            .unwrap(),
        2
    );
    assert_eq!(
        std::fs::read_to_string(meta.join("v2.metadata.json")).unwrap(),
        "{\"v\":2}"
    );
    assert_eq!(
        std::fs::read_to_string(meta.join("version-hint.text")).unwrap(),
        "2"
    );
    // A second writer that started from version 1 loses and changes nothing.
    let e = w
        .commit(&ns(&["db"]), "t", 1, b"{\"other\":true}", Some(8))
        .unwrap_err();
    assert_eq!(class(&e), "KRISHIV_ICEBERG_COMMIT_CONFLICT", "{e}");
    assert_eq!(
        std::fs::read_to_string(meta.join("v2.metadata.json")).unwrap(),
        "{\"v\":2}"
    );
    // A base that does not exist is refused rather than leaving a gap.
    let e = w.commit(&ns(&["db"]), "t", 5, b"{}", None).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_ICEBERG_COMMIT_CONFLICT", "{e}");
    assert!(!meta.join("v6.metadata.json").exists());
    // No temporary file is left behind.
    let names: Vec<String> = std::fs::read_dir(&meta)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(names.iter().all(|n| !n.ends_with(".tmp")), "{names:?}");
}

#[test]
fn a_first_commit_makes_the_table() {
    let (_d, root) = canonical_tempdir();
    let w = open(&root);
    assert_eq!(
        w.commit(&ns(&["db", "inner"]), "t", 0, b"{}", None)
            .unwrap(),
        1
    );
    let found = w.current(&ns(&["db", "inner"]), "t").unwrap().unwrap();
    assert_eq!(found.version, 1);
    assert_eq!(
        w.list_tables(&ns(&["db", "inner"])).unwrap(),
        Some(vec!["t".to_owned()])
    );
    let e = w
        .commit(&ns(&["db", "inner"]), "t", 0, b"{}", None)
        .unwrap_err();
    assert_eq!(class(&e), "KRISHIV_ICEBERG_COMMIT_CONFLICT", "{e}");
}

#[test]
fn racing_writers_commit_each_version_once() {
    let (_d, root) = canonical_tempdir();
    table(&root, &["db"], "t", 1, Some("1"));
    let w = Arc::new(open(&root));
    let threads: Vec<_> = (0..8)
        .map(|i| {
            let w = Arc::clone(&w);
            std::thread::spawn(move || {
                w.commit(
                    &ns(&["db"]),
                    "t",
                    1,
                    format!("{{\"w\":{i}}}").as_bytes(),
                    None,
                )
            })
        })
        .collect();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(
        results.iter().filter(|r| r.is_ok()).count(),
        1,
        "{results:?}"
    );
    for r in results.iter().filter_map(|r| r.as_ref().err()) {
        assert_eq!(class(r), "KRISHIV_ICEBERG_COMMIT_CONFLICT", "{r}");
    }
    assert_eq!(w.current(&ns(&["db"]), "t").unwrap().unwrap().version, 2);
}

#[test]
fn an_object_store_warehouse_refuses_writes_and_points_to_the_other_catalogs() {
    let w = HadoopWarehouse::new("lake", "s3://bucket/wh", Arc::new(AnyLocal)).unwrap();
    assert!(!w.is_local());
    let e = w.commit(&ns(&["db"]), "t", 1, b"{}", None).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    let text = e.to_string();
    for part in ["object store", "sql", "iceberg-rest"] {
        assert!(text.contains(part), "{part}: {text}");
    }
    assert!(!text.contains("bucket"), "{text}");
    let e = w.list_namespaces(&[]).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
}

#[test]
fn warehouses_are_absolute() {
    for ok in [
        "/wh",
        "file:/wh",
        "file:///wh",
        "s3://b/wh",
        "abfss://c@a.dfs.core.windows.net/wh",
    ] {
        assert!(
            HadoopWarehouse::new("lake", ok, Arc::new(AnyLocal)).is_ok(),
            "{ok}"
        );
    }
    for bad in ["wh", "", "file://host/wh", "file:wh", "/a/../b", "s3:///wh"] {
        assert!(
            HadoopWarehouse::new("lake", bad, Arc::new(AnyLocal)).is_err(),
            "{bad}"
        );
    }
}

/// A link inside the warehouse that leads out of the allowed folders is refused when it is opened.
#[cfg(unix)]
#[test]
fn a_link_out_of_the_allowed_folders_is_refused() {
    let (_d, base) = canonical_tempdir();
    let root = base.join("wh");
    let outside = base.join("outside");
    std::fs::create_dir_all(&root).unwrap();
    table(&outside, &["db"], "t", 1, Some("1"));
    std::os::unix::fs::symlink(outside.join("db"), root.join("db")).unwrap();
    let policy = Arc::new(ServerLocations::new(vec![root.clone()]));
    let w = HadoopWarehouse::new("lake", root.to_str().unwrap(), policy).unwrap();
    for e in [
        w.list_tables(&ns(&["db"])).unwrap_err(),
        w.current(&ns(&["db"]), "t").unwrap_err(),
        w.commit(&ns(&["db"]), "t", 1, b"{}", None).unwrap_err(),
    ] {
        assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{e}");
    }
    assert!(!outside.join("db/t/metadata/v2.metadata.json").exists());
}
