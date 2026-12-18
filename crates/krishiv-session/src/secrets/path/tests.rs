// SPDX-License-Identifier: Apache-2.0
use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};

fn put(dir: &Path, name: &str, body: &str, mode: u32) {
    let p = dir.join(name);
    std::fs::write(&p, body).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[test]
fn key_grammar() {
    for ok in ["password", "a.b-c_D", "k1"] {
        assert!(valid_key(ok), "{ok}");
    }
    for bad in ["", ".hidden", "..data", "a/b", "a b", "ä", "../x"] {
        assert!(!valid_key(bad), "{bad:?}");
    }
}

#[test]
fn file_provider_reads_and_strips_one_line_break() {
    let d = tempfile::tempdir().unwrap();
    put(d.path(), "pw", "s3cret\n\n", 0o600);
    assert_eq!(read_key(d.path(), "pw", Layout::File).unwrap(), "s3cret\n");
    put(d.path(), "crlf", "x\r\n", 0o400);
    assert_eq!(read_key(d.path(), "crlf", Layout::File).unwrap(), "x");
}

#[test]
fn file_provider_refuses_group_access_but_kubernetes_allows_0440() {
    let d = tempfile::tempdir().unwrap();
    put(d.path(), "g", "v", 0o640);
    assert!(matches!(
        read_key(d.path(), "g", Layout::File),
        Err(PathFailure::Mode(_))
    ));
    std::fs::create_dir(d.path().join("..data")).unwrap();
    put(d.path(), "k", "v", 0o440);
    assert_eq!(read_key(d.path(), "k", Layout::Kubernetes).unwrap(), "v");
    put(d.path(), "k0644", "v", 0o644);
    let Err(PathFailure::Mode(m)) = read_key(d.path(), "k0644", Layout::Kubernetes) else {
        panic!("0644 must be refused");
    };
    assert!(m.contains("defaultMode: 0440"));
    put(d.path(), "kw", "v", 0o460);
    assert!(matches!(
        read_key(d.path(), "kw", Layout::Kubernetes),
        Err(PathFailure::Mode(_))
    ));
}

#[test]
fn kubernetes_needs_a_data_link() {
    let d = tempfile::tempdir().unwrap();
    put(d.path(), "k", "v", 0o440);
    assert!(matches!(
        read_key(d.path(), "k", Layout::Kubernetes),
        Err(PathFailure::Unavailable(_))
    ));
}

#[test]
fn missing_directory_is_unavailable_and_missing_key_is_not_found() {
    let d = tempfile::tempdir().unwrap();
    assert!(matches!(
        read_key(&d.path().join("gone"), "k", Layout::File),
        Err(PathFailure::Unavailable(_))
    ));
    assert_eq!(
        read_key(d.path(), "nope", Layout::File),
        Err(PathFailure::NotFound)
    );
    assert_eq!(
        read_key(d.path(), "../x", Layout::File),
        Err(PathFailure::BadKey)
    );
}

#[test]
fn a_link_out_of_the_directory_is_refused() {
    let outside = tempfile::tempdir().unwrap();
    put(outside.path(), "target", "v", 0o600);
    let d = tempfile::tempdir().unwrap();
    symlink(outside.path().join("target"), d.path().join("esc")).unwrap();
    assert_eq!(
        read_key(d.path(), "esc", Layout::File),
        Err(PathFailure::Escapes)
    );
}

#[test]
fn a_link_inside_the_directory_is_followed() {
    let d = tempfile::tempdir().unwrap();
    std::fs::create_dir(d.path().join("..v1")).unwrap();
    put(&d.path().join("..v1"), "pw", "one", 0o440);
    symlink("..v1", d.path().join("..data")).unwrap();
    symlink("..data/pw", d.path().join("pw")).unwrap();
    assert_eq!(read_key(d.path(), "pw", Layout::Kubernetes).unwrap(), "one");
}

#[test]
fn size_cap_and_utf8() {
    let d = tempfile::tempdir().unwrap();
    put(
        d.path(),
        "big",
        &"a".repeat(MAX_SECRET_FILE_BYTES + 1),
        0o600,
    );
    assert!(matches!(
        read_key(d.path(), "big", Layout::File),
        Err(PathFailure::Content(_))
    ));
    put(d.path(), "ok", &"a".repeat(MAX_SECRET_FILE_BYTES), 0o600);
    assert!(read_key(d.path(), "ok", Layout::File).is_ok());
    std::fs::write(d.path().join("bin"), [0xff, 0xfe]).unwrap();
    std::fs::set_permissions(d.path().join("bin"), std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        read_key(d.path(), "bin", Layout::File),
        Err(PathFailure::Content(_))
    ));
}

/// The kubelet swap: a writer flips `..data` between generation directories and removes the old
/// one, while readers read in a loop. A healthy mount never fails with anything but a missed
/// read (three tries all landing in swaps), and a read that succeeds is one whole generation.
#[test]
fn data_swap_beside_readers() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let d = tempfile::tempdir().unwrap();
    let root = d.path().to_path_buf();
    std::fs::create_dir(root.join("..gen0")).unwrap();
    put(&root.join("..gen0"), "pw", "gen-0", 0o440);
    symlink("..gen0", root.join("..data")).unwrap();
    symlink("..data/pw", root.join("pw")).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (root, stop) = (root.clone(), Arc::clone(&stop));
        std::thread::spawn(move || {
            for n in 1..200usize {
                let next = root.join(format!("..gen{n}"));
                std::fs::create_dir(&next).unwrap();
                put(&next, "pw", &format!("gen-{n}"), 0o440);
                let tmp = root.join("..data_tmp");
                symlink(format!("..gen{n}"), &tmp).unwrap();
                std::fs::rename(&tmp, root.join("..data")).unwrap();
                std::fs::remove_dir_all(root.join(format!("..gen{}", n - 1))).unwrap();
            }
            stop.store(true, Ordering::SeqCst);
        })
    };
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (root, stop) = (root.clone(), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut reads = 0usize;
                while !stop.load(Ordering::SeqCst) {
                    match read_key(&root, "pw", Layout::Kubernetes) {
                        Ok(v) => assert!(v.starts_with("gen-"), "{v}"),
                        Err(PathFailure::NotFound) => {}
                        Err(e) => panic!("healthy mount failed: {e:?}"),
                    }
                    reads += 1;
                }
                reads
            })
        })
        .collect();
    writer.join().unwrap();
    for r in readers {
        assert!(r.join().unwrap() > 0);
    }
}
