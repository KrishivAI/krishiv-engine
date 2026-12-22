// SPDX-License-Identifier: Apache-2.0
//! Tests of the canonical form of a local directory path (`lexical_dir`, `canonical_parts`).

use std::path::Path;

use super::{canonical_parts, lexical_dir};

/// `path` as the directory checks see it: `..` folded in the text, then links resolved.
fn canonical(path: &Path) -> Option<String> {
    let lexical = lexical_dir(path).ok()?;
    let local = lexical.display.strip_prefix("file:")?.to_owned();
    canonical_parts(&krishiv_exec::files::native_path(&local))
        .map(|p| format!("file:/{}", p.join("/")))
}

#[cfg(unix)]
#[test]
fn folds_dot_dot_in_the_text_then_resolves_links_and_appends_the_rest() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let real = root.join("real");
    std::fs::create_dir(&real).unwrap();
    std::fs::create_dir(root.join("x")).unwrap();
    std::fs::create_dir(root.join("elsewhere")).unwrap();
    std::os::unix::fs::symlink(&real, root.join("link")).unwrap();
    // `l/..` is `root`, not the parent of the link's target.
    std::os::unix::fs::symlink(root.join("elsewhere"), root.join("l")).unwrap();
    let expected = format!("file:{}/new/t", real.display());
    for written in [
        real.join("new/t"),
        root.join("link/new/t"),
        root.join("x/../link/./new/t"),
        root.join("l/../link/new/t"),
        root.join("missing/../link/new/t"),
    ] {
        assert_eq!(
            canonical(&written).as_deref(),
            Some(&*expected),
            "{written:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn refuses_paths_it_cannot_make_canonical() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::os::unix::fs::symlink(dir.join("nowhere"), dir.join("dangling")).unwrap();
    std::os::unix::fs::symlink(dir.join("loop"), dir.join("loop")).unwrap();
    for path in [Path::new("relative/wh"), Path::new("file:/wh")] {
        assert!(lexical_dir(path).is_err(), "{path:?} was not refused");
    }
    for path in [
        &dir.join("dangling/t"),
        &dir.join("dangling"),
        &dir.join("loop/t"),
    ] {
        assert_eq!(canonical(path), None, "{path:?} was not refused");
    }
}
