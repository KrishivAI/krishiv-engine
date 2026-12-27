// SPDX-License-Identifier: Apache-2.0
//! What a static overwrite does with the hidden files of the old output.

use super::{Env, SaveMode, task_files};
use crate::format::FileFormat;

/// QA2-24: a static overwrite empties the directory as Spark's does: checksum files, `_` markers and hidden
/// directories of the old output go with it, the commit log stays, and a dynamic overwrite keeps them.
#[test]
fn a_static_logged_overwrite_removes_the_hidden_files_of_the_old_output() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    for f in [
        "t/.part-old.parquet.crc",
        "t/_old_marker",
        "t/.old_dir/x.txt",
    ] {
        env.put(f);
    }
    env.write_logged("t", SaveMode::Overwrite, "job-2", 2, true);
    let names = env.names("t");
    assert!(
        !names
            .iter()
            .any(|n| n.contains("crc") || n.contains("_old_marker") || n.contains(".old_dir")),
        "{names:?}"
    );
    assert!(
        names.iter().any(|n| n.contains("_krishiv_log")),
        "{names:?}"
    );
    assert_eq!(env.visible("t").len(), 1);
}

/// PY-054: a killed overwrite's complete files and the old `_SUCCESS` do not survive the next
/// overwrite; a file younger than the grace period (a concurrent write's) does.
#[test]
fn a_logged_overwrite_sweeps_unlogged_files_of_a_killed_write_and_the_old_marker() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    env.write_logged("t", SaveMode::Overwrite, "job-2", 3, false);
    let w = env
        .begin("t", SaveMode::Overwrite, "job-3")
        .unwrap()
        .unwrap();
    let w = env.rt.block_on(w.logged(&env.io)).unwrap();
    // The marker of job-1 is gone before job-3 writes anything.
    assert!(!env.names("t").iter().any(|n| n.ends_with("_SUCCESS")));
    drop(w);
    // With a one-hour grace the killed write's file stays; with none, the commit sweeps it.
    let young = env
        .begin("t", SaveMode::Overwrite, "job-4")
        .unwrap()
        .unwrap();
    let young = env.rt.block_on(young.logged(&env.io)).unwrap();
    assert!(young.log.as_ref().unwrap().stale.is_empty());
    let old = env
        .begin("t", SaveMode::Overwrite, "job-5")
        .unwrap()
        .unwrap();
    let old = env
        .rt
        .block_on(old.with_grace(chrono::Duration::zero()).logged(&env.io))
        .unwrap();
    let stale = &old.log.as_ref().unwrap().stale;
    assert!(
        stale.iter().any(|p| p.path.as_ref().contains("job-2")),
        "{stale:?}"
    );
    drop(young);
    // The commit deletes the swept file: only job-5's output is left, and visible.
    let files = task_files(&env, &old, 2);
    let o = crate::FormatOptions::defaults(crate::parquet::ParquetFormat.options());
    env.rt
        .block_on(old.commit(
            &env.io,
            &crate::parquet::ParquetFormat,
            super::schema(),
            &o,
            files,
        ))
        .unwrap();
    let data: Vec<String> = env
        .names("t")
        .into_iter()
        .filter(|n| n.ends_with(".parquet"))
        .collect();
    assert_eq!(
        data,
        vec!["t/part-00000-job-5-c000.snappy.parquet".to_owned()]
    );
    assert_eq!(
        env.visible("t"),
        vec!["part-00000-job-5-c000.snappy.parquet".to_owned()]
    );
}
