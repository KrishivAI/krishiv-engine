// SPDX-License-Identifier: Apache-2.0
//! Which paths of a local root are written as its directories hold them.

use std::os::unix::fs::symlink;

use object_store::path::Path;

use super::own_spelling::is_own_spelling;

#[test]
fn a_path_is_its_own_spelling_only_under_the_name_the_directory_holds() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().canonicalize().unwrap();
    std::fs::create_dir(dir.join("data")).unwrap();
    std::fs::write(dir.join("data/x.parquet"), b"x").unwrap();
    std::fs::write(dir.join("data/a%20b"), b"x").unwrap();
    symlink("data", dir.join("link")).unwrap();
    symlink("nowhere", dir.join("dangling")).unwrap();
    let own = |path: &str| is_own_spelling(&dir, &Path::parse(path).unwrap());

    for path in ["data", "data/x.parquet", "data/a%20b", "link", "dangling"] {
        assert!(own(path), "{path}");
    }
    // Nothing is there to remove.
    for path in ["missing", "missing/x", "data/x.parquet/below"] {
        assert!(own(path), "{path}");
    }
    // The same file under another name.
    assert!(!own("link/x.parquet"));

    // Where the file system ignores case, another case is another spelling; elsewhere it names
    // nothing.
    for path in ["DATA/x.parquet", "data/X.PARQUET", "LINK"] {
        let same_file = dir.join(path).symlink_metadata().is_ok();
        assert_eq!(own(path), !same_file, "{path}");
    }
}
