// SPDX-License-Identifier: Apache-2.0
//! Tests of the checked walk to a secret file: links, modes, the size cap and UTF-8.

use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};

#[expect(clippy::unwrap_used, reason = "test helper")]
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
    std::fs::create_dir(d.path().join("..gen")).unwrap();
    symlink("..gen", d.path().join("..data")).unwrap();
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
    // A directory (not a link) named `..data` is not a kubelet mount.
    std::fs::create_dir(d.path().join("..data")).unwrap();
    assert!(matches!(
        read_key(d.path(), "k", Layout::Kubernetes),
        Err(PathFailure::Unavailable(_))
    ));
}

#[test]
fn a_fifo_is_refused_without_waiting_for_a_writer() {
    let d = tempfile::tempdir().unwrap();
    let fifo = d.path().join("k");
    let made = std::process::Command::new("mkfifo")
        .args(["-m", "600"])
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(made.success());
    let Err(PathFailure::Mode(m)) = read_key(d.path(), "k", Layout::File) else {
        panic!("a FIFO must be refused");
    };
    assert!(m.contains("not a regular file"), "{m}");
}

/// A writer in the directory swaps the key between a file and a link to a 0600 file outside;
/// no read may return the outside value. The writer only links and renames, so it swaps many times
/// in each read.
#[test]
fn a_link_swapped_in_after_the_check_is_never_read() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let outside = tempfile::tempdir().unwrap();
    put(outside.path(), "tls.key", "OUTSIDE", 0o600);
    let d = tempfile::tempdir().unwrap();
    let root = d.path().to_path_buf();
    put(&root, "plain", "inside", 0o600);
    std::fs::copy(root.join("plain"), root.join("k")).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let swapper = {
        let (root, stop) = (root.clone(), Arc::clone(&stop));
        let target = outside.path().join("tls.key");
        std::thread::spawn(move || {
            let (file_tmp, link_tmp) = (root.join("f.tmp"), root.join("l.tmp"));
            while !stop.load(Ordering::SeqCst) {
                std::fs::hard_link(root.join("plain"), &file_tmp).unwrap();
                std::fs::rename(&file_tmp, root.join("k")).unwrap();
                symlink(&target, &link_tmp).unwrap();
                std::fs::rename(&link_tmp, root.join("k")).unwrap();
            }
        })
    };
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let root = root.clone();
            std::thread::spawn(move || {
                for _ in 0..5_000 {
                    match read_key(&root, "k", Layout::File) {
                        Ok(v) => assert_eq!(v, "inside", "a swapped-in link was read"),
                        Err(PathFailure::Escapes | PathFailure::NotFound) => {}
                        Err(e) => panic!("unexpected failure: {e:?}"),
                    }
                }
            })
        })
        .collect();
    let outcome: Vec<_> = readers
        .into_iter()
        .map(std::thread::JoinHandle::join)
        .collect();
    stop.store(true, Ordering::SeqCst);
    swapper.join().unwrap();
    for r in outcome {
        r.unwrap();
    }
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

/// Every way out, whatever it points to: `..` past the directory (also from a directory below
/// it), an absolute link (also back inside), a linked directory.
#[test]
fn no_link_leaves_the_directory() {
    let base = tempfile::tempdir().unwrap();
    let (root, outside) = (base.path().join("root"), base.path().join("out"));
    std::fs::create_dir_all(root.join("sub")).unwrap();
    std::fs::create_dir(&outside).unwrap();
    put(&outside, "v", "OUTSIDE", 0o600);
    put(&root, "in", "inside", 0o600);
    symlink(&outside, root.join("sub/abs")).unwrap();
    symlink("../../out", root.join("sub/rel")).unwrap();
    for (key, target) in [
        ("up", "../out/v".to_owned()),
        ("up-again", "sub/../../out/v".to_owned()),
        ("through-abs", "sub/abs/v".to_owned()),
        ("through-rel", "sub/rel/v".to_owned()),
        ("abs-inside", root.join("in").display().to_string()),
    ] {
        symlink(target, root.join(key)).unwrap();
        assert_eq!(
            read_key(&root, key, Layout::File),
            Err(PathFailure::Escapes),
            "{key}"
        );
    }
    symlink("sub/.././/in", root.join("back")).unwrap();
    assert_eq!(read_key(&root, "back", Layout::File).unwrap(), "inside");
}

#[test]
fn a_link_loop_a_directory_and_a_file_used_as_one_are_refused() {
    let d = tempfile::tempdir().unwrap();
    std::fs::create_dir(d.path().join("sub")).unwrap();
    put(d.path(), "in", "inside", 0o600);
    for (key, target) in [
        ("loop", "loop"),
        ("dot", "."),
        ("below", "in/x"),
        ("gone", "nope"),
    ] {
        symlink(target, d.path().join(key)).unwrap();
    }
    let read = |key| read_key(d.path(), key, Layout::File);
    assert!(matches!(read("loop"), Err(PathFailure::Unavailable(_))));
    assert!(matches!(read("below"), Err(PathFailure::Unavailable(_))));
    assert!(matches!(read("dot"), Err(PathFailure::Mode(_))));
    assert!(matches!(read("sub"), Err(PathFailure::Mode(_))));
    assert_eq!(read("gone"), Err(PathFailure::NotFound));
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
    put(d.path(), "big", &"a".repeat(MAX_FILE_BYTES + 1), 0o600);
    assert!(matches!(
        read_key(d.path(), "big", Layout::File),
        Err(PathFailure::Content(_))
    ));
    put(d.path(), "ok", &"a".repeat(MAX_FILE_BYTES), 0o600);
    assert_eq!(
        read_key(d.path(), "ok", Layout::File).unwrap(),
        "a".repeat(MAX_FILE_BYTES)
    );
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
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};
    let d = tempfile::tempdir().unwrap();
    let root = d.path().to_path_buf();
    std::fs::create_dir(root.join("..gen0")).unwrap();
    put(&root.join("..gen0"), "pw", "gen-0", 0o440);
    symlink("..gen0", root.join("..data")).unwrap();
    symlink("..data/pw", root.join("pw")).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    // Every reader reads once before the writer starts, so each counts at least one read.
    let started = Arc::new(Barrier::new(5));
    let writer = {
        let (root, stop, started) = (root.clone(), Arc::clone(&stop), Arc::clone(&started));
        std::thread::spawn(move || {
            started.wait();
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
            let (root, stop, started) = (root.clone(), Arc::clone(&stop), Arc::clone(&started));
            std::thread::spawn(move || {
                let mut reads = 0usize;
                let mut first = true;
                while first || !stop.load(Ordering::SeqCst) {
                    let read = read_key(&root, "pw", Layout::Kubernetes);
                    // Before anything here can fail: the writer waits for every reader.
                    if first {
                        first = false;
                        started.wait();
                    }
                    match read {
                        Ok(v) => assert!((0..200).any(|n| *v == *format!("gen-{n}")), "{v}"),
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
