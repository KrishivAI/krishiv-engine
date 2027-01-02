// SPDX-License-Identifier: Apache-2.0
//! `OPTIMIZE` and `VACUUM` on tables that the engine wrote. The counts are lance-spark's, recorded
//! in `MAINTAIN.json`.

use std::collections::BTreeMap;

use super::*;
use crate::{LanceOptimizeMetrics, LanceOptimizeOptions, LanceVacuumMetrics, LanceVacuumOptions};

fn named(options: &[(&str, &str)]) -> BTreeMap<String, String> {
    let options = options.iter().map(|(k, v)| ((*k).into(), (*v).into()));
    options.collect()
}

async fn optimize(
    folder: &Path,
    options: &[(&str, &str)],
) -> Result<LanceOptimizeMetrics, KrishivError> {
    let options = LanceOptimizeOptions::parse(&named(options))?;
    let table = latest(folder).await.writable(Handle::current());
    table.optimize(&options).await
}

async fn vacuum(
    folder: &Path,
    options: &[(&str, &str)],
) -> Result<LanceVacuumMetrics, KrishivError> {
    let options = LanceVacuumOptions::parse(&named(options))?;
    let table = latest(folder).await.writable(Handle::current());
    table.vacuum(options).await
}

/// Versions 1 to 3 append two rows each, and version 4 replaces them all with 20 and 21.
async fn four_versions(folder: &Path) {
    let schema = columns();
    let new = new_table(folder, &schema);
    store(&new, WriteMode::Append, &schema, vec![rows(0..2)])
        .await
        .unwrap();
    for (mode, values) in [
        (WriteMode::Append, 2..4),
        (WriteMode::Append, 4..6),
        (WriteMode::Truncate, 20..22),
    ] {
        let target = latest(folder).await.writable(Handle::current());
        store(&target, mode, &schema, vec![rows(values)])
            .await
            .unwrap();
    }
}

async fn opens(folder: &Path, version: u64) -> bool {
    plan(folder, LanceRef::Version(version), nowhere())
        .await
        .is_ok()
}

/// Every file below `folder`.
fn all_files(folder: &Path) -> BTreeSet<std::path::PathBuf> {
    let mut files = BTreeSet::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(all_files(&path));
        } else {
            files.insert(path);
        }
    }
    files
}

#[tokio::test]
async fn optimize_joins_small_fragments_and_then_has_nothing_to_do() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    let new = new_table(&folder, &schema);
    store(&new, WriteMode::Append, &schema, vec![rows(0..2)])
        .await
        .unwrap();
    for start in [2, 4] {
        let target = latest(&folder).await.writable(Handle::current());
        let more = vec![rows(start..start + 2)];
        store(&target, WriteMode::Append, &schema, more)
            .await
            .unwrap();
    }

    let done = optimize(&folder, &[("target_rows_per_fragment", "6")])
        .await
        .unwrap();
    assert_eq!((done.fragments_removed, done.fragments_added), (3, 1));
    assert_eq!((done.files_removed, done.files_added), (3, 1));
    let table = latest(&folder).await;
    // Lance reserves the ids of the new fragments in a version of its own.
    assert_eq!(table.version(), 5);
    let mut read = numbers(&table).await.unwrap();
    read.sort_unstable();
    assert_eq!(read, [0, 1, 2, 3, 4, 5]);

    let again = optimize(&folder, &[("target_rows_per_fragment", "6")])
        .await
        .unwrap();
    assert_eq!(again, LanceOptimizeMetrics::default());
    assert_eq!(latest(&folder).await.version(), 5);
}

#[tokio::test]
async fn optimize_refuses_wrong_options() {
    for (name, value) in [
        ("num_threads", "x"),
        ("num_threads", "0"),
        ("materialize_deletions_threshold", "2"),
        ("materialize_deletions_threshold", "NaN"),
        ("no_such", "1"),
    ] {
        let error = LanceOptimizeOptions::parse(&named(&[(name, value)])).unwrap_err();
        assert!(error.to_string().contains(name), "{error}");
    }
}

#[tokio::test]
async fn a_plain_vacuum_keeps_young_versions() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    four_versions(&folder).await;
    let before = all_files(&folder);
    let done = vacuum(&folder, &[]).await.unwrap();
    assert_eq!(done, LanceVacuumMetrics::default());
    assert_eq!(all_files(&folder), before);
}

#[tokio::test]
async fn vacuum_deletes_old_versions_and_the_files_only_they_need() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    four_versions(&folder).await;

    // Version 3 still has the files of 1 and 2.
    let done = vacuum(&folder, &[("before_version", "3")]).await.unwrap();
    assert_eq!((done.old_versions, done.transaction_files_removed), (2, 2));
    assert_eq!((done.data_files_removed, done.failed_deletes), (0, 0));
    assert!(done.bytes_removed > 0);
    assert!(!opens(&folder, 2).await);
    let third = plan(&folder, LanceRef::Version(3), nowhere())
        .await
        .unwrap();
    assert_eq!(numbers(&third).await.unwrap(), [0, 1, 2, 3, 4, 5]);

    // The newest version stays, whatever the limit.
    let done = vacuum(&folder, &[("before_version", "999")]).await.unwrap();
    assert_eq!((done.old_versions, done.data_files_removed), (1, 3));
    assert!(!opens(&folder, 3).await);
    let table = latest(&folder).await;
    assert_eq!(table.version(), 4);
    assert_eq!(numbers(&table).await.unwrap(), [20, 21]);
    assert_eq!(data_files(&folder).len(), 1);
}

#[tokio::test]
async fn an_old_version_with_a_tag_stops_vacuum_or_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    four_versions(&folder).await;
    let table = latest(&folder).await;
    let lance = table.inner.latest.as_ref().unwrap();
    lance.tags().create("keep", 2).await.unwrap();

    let before = all_files(&folder);
    let error = vacuum(&folder, &[("before_version", "4")])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("keep (version 2)"), "{error}");
    assert_eq!(all_files(&folder), before);

    let options = [
        ("before_version", "4"),
        ("error_if_tagged_old_versions", "false"),
    ];
    let done = vacuum(&folder, &options).await.unwrap();
    assert_eq!((done.old_versions, done.data_files_removed), (2, 1));
    assert!(!opens(&folder, 1).await && !opens(&folder, 3).await);
    let kept = plan(&folder, LanceRef::Version(2), nowhere())
        .await
        .unwrap();
    assert_eq!(numbers(&kept).await.unwrap(), [0, 1, 2, 3]);
}

#[tokio::test]
async fn a_branch_keeps_the_version_it_starts_from() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    four_versions(&folder).await;
    let table = latest(&folder).await;
    let lance = table.inner.latest.as_ref().unwrap();
    branch(lance, &folder, "side", 2).await;

    let done = vacuum(&folder, &[("before_version", "999")]).await.unwrap();
    assert_eq!((done.old_versions, done.data_files_removed), (2, 1));
    let side = plan(&folder, LanceRef::Branch("side".into()), nowhere())
        .await
        .unwrap();
    assert_eq!(numbers(&side).await.unwrap(), [0, 1, 2, 3]);
}

#[tokio::test]
async fn a_file_that_no_version_names_goes_only_when_it_is_old() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    four_versions(&folder).await;
    let (young, old) = (
        folder.join("data/young.lance"),
        folder.join("data/old.lance"),
    );
    let foreign = folder.join("data/notes.txt");
    let days = |n: u64| std::time::SystemTime::now() - std::time::Duration::from_secs(n * 86_400);
    for (path, age) in [(&young, 6), (&old, 8), (&foreign, 8)] {
        std::fs::write(path, b"x").unwrap();
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_modified(days(age)).unwrap();
    }

    let done = vacuum(&folder, &[]).await.unwrap();
    assert_eq!((done.data_files_removed, done.bytes_removed), (1, 1));
    assert!(young.exists() && foreign.exists() && !old.exists());
}

#[tokio::test]
async fn a_manifest_that_cannot_be_read_stops_vacuum() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    four_versions(&folder).await;
    let target = latest(&folder).await.writable(Handle::current());
    let first = plan(&folder, LanceRef::Version(1), nowhere())
        .await
        .unwrap();
    assert_eq!(first.version(), 1);
    // Manifest names count down, so the oldest version is the last name.
    let versions = all_files(&folder.join("_versions"));
    let mut manifests = versions
        .iter()
        .filter(|f| f.extension().is_some_and(|e| e == "manifest"));
    std::fs::write(manifests.next_back().unwrap(), b"broken").unwrap();

    let before = all_files(&folder);
    let options = LanceVacuumOptions::parse(&named(&[("before_version", "3")])).unwrap();
    assert!(target.vacuum(options).await.is_err());
    assert_eq!(all_files(&folder), before);
}

#[tokio::test]
async fn an_old_version_takes_no_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    four_versions(&folder).await;
    let old = plan(&folder, LanceRef::Version(2), nowhere())
        .await
        .unwrap()
        .writable(Handle::current());
    assert!(old.vacuum(LanceVacuumOptions::default()).await.is_err());
    assert!(
        old.optimize(&LanceOptimizeOptions::default())
            .await
            .is_err()
    );
}
