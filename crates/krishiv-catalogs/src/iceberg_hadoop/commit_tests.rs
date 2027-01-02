// SPDX-License-Identifier: Apache-2.0
//! [`HadoopWarehouse::commit`]: the next version, conflicts, the version hint, and the staged files it refuses.

use std::path::Path;

use super::HadoopCommit;
use super::tests::{canonical_tempdir, ns, open, table};

const STAGED: &str = "00000-a.metadata.json";

fn stage(meta: &Path, name: &str, text: &str) {
    std::fs::write(meta.join(name), text).unwrap();
}

#[test]
fn a_commit_gives_the_staged_file_the_next_version() {
    let (_guard, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 1, Some("1"));
    stage(&meta, STAGED, "new");
    let w = open(&root);
    let done = w
        .commit(&ns(&["db"]), "t", "v1.metadata.json", STAGED)
        .unwrap();
    assert!(matches!(done, HadoopCommit::Committed), "{done:?}");
    assert_eq!(
        std::fs::read_to_string(meta.join("v2.metadata.json")).unwrap(),
        "new"
    );
    assert_eq!(
        std::fs::read_to_string(meta.join("version-hint.text")).unwrap(),
        "2"
    );
    // Neither the staged name nor the hint's temporary file stays.
    assert_eq!(std::fs::read_dir(&meta).unwrap().count(), 3);
}

#[test]
fn a_commit_on_an_older_base_is_a_conflict_and_changes_nothing() {
    let (_guard, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 2, Some("1"));
    stage(&meta, STAGED, "late");
    let done = open(&root)
        .commit(&ns(&["db"]), "t", "v1.metadata.json", STAGED)
        .unwrap();
    assert!(matches!(done, HadoopCommit::Conflict), "{done:?}");
    assert_eq!(
        std::fs::read_to_string(meta.join("v2.metadata.json")).unwrap(),
        "{\"v\":2}"
    );
    assert!(meta.join(STAGED).exists());
    assert!(!meta.join("v3.metadata.json").exists());
}

#[test]
fn of_many_writers_on_one_base_exactly_one_wins() {
    let (_guard, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 1, Some("1"));
    let w = open(&root);
    let names: Vec<String> = (0..8).map(|i| format!("0000{i}-x.metadata.json")).collect();
    for n in &names {
        stage(&meta, n, n);
    }
    let barrier = std::sync::Barrier::new(names.len());
    let won: Vec<&String> = std::thread::scope(|scope| {
        let running: Vec<_> = names
            .iter()
            .map(|n| {
                let (w, barrier) = (&w, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    match w.commit(&ns(&["db"]), "t", "v1.metadata.json", n).unwrap() {
                        HadoopCommit::Committed => Some(n),
                        HadoopCommit::Conflict => None,
                        other => panic!("{other:?}"),
                    }
                })
            })
            .collect();
        running
            .into_iter()
            .filter_map(|t| t.join().unwrap())
            .collect()
    });
    assert_eq!(won.len(), 1, "{won:?}");
    assert_eq!(
        &std::fs::read_to_string(meta.join("v2.metadata.json")).unwrap(),
        won[0]
    );
    assert!(!meta.join("v3.metadata.json").exists());
}

#[test]
fn a_missing_hint_is_written() {
    let (_guard, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 1, None);
    stage(&meta, STAGED, "new");
    let done = open(&root)
        .commit(&ns(&["db"]), "t", "v1.metadata.json", STAGED)
        .unwrap();
    assert!(matches!(done, HadoopCommit::Committed), "{done:?}");
    assert_eq!(
        std::fs::read_to_string(meta.join("version-hint.text")).unwrap(),
        "2"
    );
}

#[cfg(unix)]
#[test]
fn the_hint_is_written_by_one_commit_at_a_time() {
    let (_guard, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 1, Some("1"));
    stage(&meta, STAGED, "new");
    let hint = meta.join("version-hint.text");
    let turn = std::fs::File::open(&meta).unwrap();
    turn.lock().unwrap();
    std::thread::scope(|s| {
        let commit = s.spawn(|| {
            open(&root)
                .commit(&ns(&["db"]), "t", "v1.metadata.json", STAGED)
                .unwrap()
        });
        while !meta.join("v2.metadata.json").exists() {
            std::thread::yield_now();
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(std::fs::read_to_string(&hint).unwrap(), "1");
        // A later commit's hint, written during its turn, stays.
        std::fs::write(&hint, "3").unwrap();
        drop(turn);
        assert!(matches!(commit.join().unwrap(), HadoopCommit::Committed));
    });
    assert_eq!(std::fs::read_to_string(&hint).unwrap(), "3");
}

#[test]
fn what_cannot_be_committed_fails_and_changes_nothing() {
    let (_guard, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 1, Some("1"));
    stage(&meta, STAGED, "new");
    let w = open(&root);
    for (name, base, staged) in [
        ("nope", "v1.metadata.json", STAGED),
        ("t", "00000-b.metadata.json", STAGED),
        ("t", "v1.metadata.json", "missing.metadata.json"),
        ("t", "v1.metadata.json", "../metadata/00000-a.metadata.json"),
    ] {
        let done = w.commit(&ns(&["db"]), name, base, staged).unwrap();
        assert!(
            matches!(done, HadoopCommit::Failed(_)),
            "{name} {base} {staged}: {done:?}"
        );
    }
    assert!(!meta.join("v2.metadata.json").exists());
    assert!(meta.join(STAGED).exists());
}

#[cfg(unix)]
#[test]
fn a_staged_symbolic_link_is_refused() {
    let (_guard, root) = canonical_tempdir();
    let meta = table(&root, &["db"], "t", 1, Some("1"));
    std::os::unix::fs::symlink(meta.join("v1.metadata.json"), meta.join(STAGED)).unwrap();
    let done = open(&root)
        .commit(&ns(&["db"]), "t", "v1.metadata.json", STAGED)
        .unwrap();
    assert!(matches!(done, HadoopCommit::Failed(_)), "{done:?}");
    assert!(!meta.join("v2.metadata.json").exists());
}
