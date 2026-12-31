// SPDX-License-Identifier: Apache-2.0
//! Spill directory tests: opening the directory, reclaiming dead sessions and choosing the default location.

use super::*;

#[test]
fn open_removes_sessions_of_dead_processes_only() {
    let dir = TestDir::new();
    dir.create();
    // A crashed process's session: lock file nobody holds, directory with data.
    fs::create_dir_all(dir.0.join("krishiv-spill-123-abc-0/q0")).unwrap();
    fs::write(dir.0.join("krishiv-spill-123-abc-0/q0/0.spill"), b"junk").unwrap();
    fs::write(dir.0.join("krishiv-spill-123-abc-0.lock"), b"").unwrap();
    // A lock whose directory is already gone, and a directory whose lock is.
    fs::write(dir.0.join("krishiv-spill-124-abc-0.lock"), b"").unwrap();
    fs::create_dir_all(dir.0.join("krishiv-spill-125-abc-0/q0")).unwrap();
    // Not ours: other names, bad ids, plain files with our prefix.
    fs::write(dir.0.join("notes.txt"), b"keep").unwrap();
    fs::create_dir_all(dir.0.join("krishiv-spill-NOT_AN_ID")).unwrap();
    fs::write(dir.0.join("krishiv-spill-NOT_AN_ID.lock"), b"").unwrap();
    fs::write(dir.0.join("krishiv-spill-126"), b"a file, not a session").unwrap();

    let live = SpillManager::open(&dir.config(SpillCodec::Lz4)).unwrap();
    assert_eq!(live.stale_sessions_removed(), 3);
    let live_session = live.session_dir().to_path_buf();
    let live_name = live_session
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let mut expected = vec![
        "krishiv-spill-126".to_owned(),
        "krishiv-spill-NOT_AN_ID".to_owned(),
        "krishiv-spill-NOT_AN_ID.lock".to_owned(),
        live_name.clone(),
        format!("{live_name}.lock"),
        "notes.txt".to_owned(),
    ];
    expected.sort();
    assert_eq!(entries(&dir.0), expected);

    // A second process-like opener must leave the live session alone.
    let scope = live.scope().unwrap();
    let second = SpillManager::open(&dir.config(SpillCodec::Lz4)).unwrap();
    assert_eq!(second.stale_sessions_removed(), 0);
    assert!(scope.dir().exists());
    drop(second);
    assert!(live_session.exists());
    drop((scope, live));
    assert!(!live_session.exists());
}

#[cfg(unix)]
#[test]
fn open_never_follows_planted_symlinks() {
    let dir = TestDir::new();
    let victim = TestDir::new();
    dir.create();
    victim.create();
    fs::write(victim.0.join("precious"), b"data").unwrap();
    std::os::unix::fs::symlink(&victim.0, dir.0.join("krishiv-spill-777-a-0")).unwrap();
    fs::write(dir.0.join("krishiv-spill-777-a-0.lock"), b"").unwrap();
    let manager = SpillManager::open(&dir.config(SpillCodec::Lz4)).unwrap();
    assert!(victim.0.join("precious").exists());
    drop(manager);
    assert!(victim.0.join("precious").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn check_spill_root_agrees_with_open_without_touching_the_directory() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TestDir::new();
    dir.create();
    for (mode, ok) in [(0o777, false), (0o770, false), (0o700, true)] {
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(mode)).unwrap();
        assert_eq!(super::check_spill_root(&dir.0).is_ok(), ok, "{mode:o}");
        // No session, lock or probe was left behind.
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
    }
    // Missing: created private at start, so it passes.
    assert!(super::check_spill_root(&dir.0.join("missing")).is_ok());
}

#[cfg(unix)]
#[test]
fn open_checks_who_owns_and_can_write_the_directory() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let dir = TestDir::new();
    dir.create();
    for (mode, ok) in [
        (0o777, false),
        (0o775, false),
        (0o757, false),
        (0o755, true),
    ] {
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(mode)).unwrap();
        let opened = SpillManager::open(&dir.config(SpillCodec::Lz4));
        match (opened, ok) {
            (Ok(_), true) => {}
            (Err(e), false) => {
                assert!(is_io(&e, "use"), "{mode:o}: {e:?}");
                // QA3-3: the refusal says what to change.
                assert!(e.to_string().contains("chmod go-w"), "{mode:o}: {e}");
            }
            (other, _) => panic!("mode {mode:o}: {other:?}"),
        }
    }
    // A shared sticky directory (mode 1777, like `/tmp` for its owner, root) is refused too, but
    // the advice is a private subdirectory: `chmod go-w` there would break every other user.
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o1777)).unwrap();
    let e = SpillManager::open(&dir.config(SpillCodec::Lz4)).unwrap_err();
    assert!(is_io(&e, "use"), "{e:?}");
    assert!(e.to_string().contains("mkdir -m 700"), "{e}");
    assert!(!e.to_string().contains("chmod"), "{e}");
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o755)).unwrap();
    // Another owner is refused, whatever the mode.
    let meta = fs::metadata(&dir.0).unwrap();
    assert!(dir::validate_owner_and_mode(&meta, meta.uid()).is_ok());
    assert!(dir::validate_owner_and_mode(&meta, meta.uid() + 1).is_err());
    // A symlink is refused, not followed.
    let link = TestDir::new();
    std::os::unix::fs::symlink(&dir.0, &link.0).unwrap();
    let err = SpillManager::open(&dir.config(SpillCodec::Lz4).with_dir(&link.0)).unwrap_err();
    assert!(is_io(&err, "use"), "{err:?}");
    // What we create is private.
    let manager = SpillManager::open(&dir.config(SpillCodec::Lz4)).unwrap();
    let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(manager.session_dir()), 0o700);
    let scope = manager.scope().unwrap();
    let file = write_file(
        &scope,
        &Pool::new(None),
        &[int_batch(0, 3, Weights::Const(1))],
    );
    assert_eq!((mode(scope.dir()), mode(file.path())), (0o700, 0o600));
    let fresh = TestDir::new();
    SpillManager::open(&fresh.config(SpillCodec::Lz4)).unwrap();
    assert_eq!(mode(&fresh.0), 0o700);
}

#[test]
fn network_file_systems_are_recognised() {
    let mounts = "/dev/sda1 / ext4 rw 0 0\nsrv:/x /mnt/nfs nfs4 rw 0 0\nsrv:/y /mnt/nfs/local ext4 rw 0 0\nfuse /home/u/fs fuse.sshfs rw 0 0\n";
    let at = |p: &str| dir::network_fs_in(mounts, Path::new(p));
    assert_eq!(at("/mnt/nfs/spill"), Some("nfs4".to_owned()));
    assert_eq!(at("/home/u/fs/q"), Some("fuse.sshfs".to_owned()));
    assert_eq!(at("/mnt/nfs/local/q"), None, "the longest mount point wins");
    assert_eq!(at("/var/tmp"), None);
}

#[test]
fn mount_types_are_found_by_longest_mount_point() {
    let mounts = "/dev/sda1 / ext4 rw 0 0\ntmpfs /run/user/1000 tmpfs rw 0 0\ntmpfs /tmp tmpfs rw 0 0\n/dev/sda2 /var/tmp ext4 rw 0 0\n";
    let at = |p: &str| dir::mount_type_in(mounts, Path::new(p));
    assert_eq!(at("/run/user/1000/krishiv-spill").as_deref(), Some("tmpfs"));
    assert_eq!(at("/tmp/x").as_deref(), Some("tmpfs"));
    assert_eq!(at("/var/tmp/krishiv-spill-1000").as_deref(), Some("ext4"));
    assert_eq!(at("/home/u/.cache").as_deref(), Some("ext4"));
}

#[test]
fn the_default_spill_dir_avoids_ram_file_systems() {
    let c = |s: &str| std::path::PathBuf::from(s);
    let candidates = [
        c("/home/u/.cache/krishiv/spill"),
        c("/var/tmp/s"),
        c("/tmp/s"),
    ];
    // The first disk-backed candidate wins.
    let on_ram = |p: &Path| p.starts_with("/home/u") || p.starts_with("/tmp");
    let all = |_: &Path| true;
    assert_eq!(
        dir::choose_default(&candidates, on_ram, all),
        c("/var/tmp/s")
    );
    assert_eq!(
        dir::choose_default(&candidates, |_| false, all),
        candidates[0]
    );
    // All on RAM: still a usable directory (the first preference).
    assert_eq!(
        dir::choose_default(&candidates, |_| true, all),
        candidates[0]
    );
    assert_eq!(
        dir::choose_default(&[], |_| true, all),
        std::env::temp_dir()
    );
}

#[test]
fn the_default_spill_dir_skips_unwritable_candidates() {
    // QA3-1: `docker run --read-only --tmpfs /tmp`: the home cache and
    // /var/tmp are on the read-only root, /tmp is a writable tmpfs. Spark
    // spills under /tmp there; so does the default.
    let c = |s: &str| std::path::PathBuf::from(s);
    let candidates = [
        c("/root/.cache/krishiv/spill"),
        c("/var/tmp/s"),
        c("/tmp/s"),
    ];
    let on_ram = |p: &Path| p.starts_with("/tmp");
    let only_tmp = |p: &Path| p.starts_with("/tmp");
    assert_eq!(
        dir::choose_default(&candidates, on_ram, only_tmp),
        c("/tmp/s")
    );
    // A writable disk still beats a writable RAM file system.
    let not_home = |p: &Path| !p.starts_with("/root");
    assert_eq!(
        dir::choose_default(&candidates, on_ram, not_home),
        c("/var/tmp/s")
    );
    // Nothing writable: the first, whose creation error names it.
    assert_eq!(
        dir::choose_default(&candidates, on_ram, |_| false),
        candidates[0]
    );
}

#[cfg(target_os = "linux")]
#[test]
fn writable_reads_the_nearest_existing_ancestor() {
    let tmp = tempfile::tempdir().unwrap();
    assert!(dir::writable(&tmp.path().join("a/b/c")));
    let ro = tmp.path().join("ro");
    std::fs::create_dir(&ro).unwrap();
    std::fs::set_permissions(&ro, std::os::unix::fs::PermissionsExt::from_mode(0o500)).unwrap();
    // root ignores the mode bits, so only assert the refusal for others.
    if rustix::process::geteuid().as_raw() != 0 {
        assert!(!dir::writable(&ro.join("x")));
    }
    // A file where a directory would go cannot be created under.
    let f = tmp.path().join("f");
    std::fs::write(&f, b"").unwrap();
    assert!(!dir::writable(&f.join("x")));
    std::fs::set_permissions(&ro, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
}

#[test]
fn open_fails_typed_when_the_directory_is_unusable() {
    let dir = TestDir::new();
    fs::write(&dir.0, b"a file").unwrap();
    let err = SpillManager::open(&dir.config(SpillCodec::Lz4)).unwrap_err();
    assert!(matches!(err, SpillError::Io { .. }), "{err:?}");
    assert_eq!(class(&err), ErrorClass::KrishivSpillIoError);
    // Below a file nothing can be created either.
    let nested = SpillConfig {
        dir: dir.0.join("sub"),
        ..SpillConfig::default()
    };
    assert!(is_io(&SpillManager::open(&nested).unwrap_err(), "create"));
}

#[test]
fn a_lock_not_yet_published_is_never_reclaimed_and_a_dead_one_is() {
    let dir = TestDir::new();
    dir.create();
    // A start in progress holds its unpublished lock: another start must not
    // touch it (the race that let concurrent starts exhaust their ids).
    let held = dir.0.join(".krishiv-spill-new-1-a-0-0");
    let held_file = fs::File::create(&held).unwrap();
    held_file.lock().unwrap();
    // One whose process died, and one that is not ours.
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    for name in [".krishiv-spill-new-2-a-0-0", ".krishiv-spill-new-NOT_AN_ID"] {
        let f = fs::File::create(dir.0.join(name)).unwrap();
        f.set_modified(old).unwrap();
    }
    // And a fresh unlocked one: its creator may be about to lock it.
    fs::write(dir.0.join(".krishiv-spill-new-3-a-0-0"), b"").unwrap();

    let manager = SpillManager::open(&dir.config(SpillCodec::Lz4)).unwrap();
    let names = entries(&dir.0);
    assert!(names.contains(&".krishiv-spill-new-1-a-0-0".to_owned()));
    assert!(names.contains(&".krishiv-spill-new-NOT_AN_ID".to_owned()));
    assert!(names.contains(&".krishiv-spill-new-3-a-0-0".to_owned()));
    assert!(!names.contains(&".krishiv-spill-new-2-a-0-0".to_owned()));
    // Opening leaves no unpublished lock of its own behind.
    assert_eq!(
        names
            .iter()
            .filter(|n| n.starts_with(".krishiv-spill-new-"))
            .count(),
        3
    );
    drop(manager);
}

#[test]
fn a_stale_session_that_is_a_plain_file_is_reclaimed() {
    let dir = TestDir::new();
    dir.create();
    // A session "directory" that is a regular file (damaged or planted): the
    // unlocked lock lets it go, and both the file and the lock are removed.
    let id = "9-a-0-0";
    let session = dir.0.join(format!("{}{id}", dir::PREFIX));
    let lock = dir
        .0
        .join(format!("{}{id}{}", dir::PREFIX, dir::LOCK_SUFFIX));
    fs::write(&session, b"not a directory").unwrap();
    fs::write(&lock, b"").unwrap();
    assert!(dir::reclaim(&dir.0, id, &lock));
    assert!(!session.exists());
    assert!(!lock.exists());
}

#[test]
fn the_default_candidates_ignore_empty_cache_and_home_values() {
    use std::ffi::OsString;
    let os = |s: &str| Some(OsString::from(s));
    let first = |c: Vec<PathBuf>| c.first().cloned().unwrap();
    // XDG_CACHE_HOME wins when set.
    let c = dir::candidates_for("u", os("/x"), os("/h"));
    assert_eq!(first(c), PathBuf::from("/x/krishiv/spill"));
    // Empty XDG falls back to HOME/.cache.
    let c = dir::candidates_for("u", os(""), os("/h"));
    assert_eq!(first(c), PathBuf::from("/h/.cache/krishiv/spill"));
    // A relative XDG value ("." included) is ignored (XDG spec): HOME/.cache, never `./krishiv/spill`.
    for xdg in [".", "rel", "./cache"] {
        let c = dir::candidates_for("u", os(xdg), os("/h"));
        assert_eq!(first(c), PathBuf::from("/h/.cache/krishiv/spill"), "{xdg}");
    }
    // Both empty, relative or unset: no cache candidate, only the temporary ones.
    for (xdg, home) in [(os(""), os("")), (None, None), (os("."), os("."))] {
        let c = dir::candidates_for("u", xdg, home);
        assert!(c.iter().all(|p| !p.ends_with("krishiv/spill")), "{c:?}");
        assert!(c.last().unwrap().ends_with("krishiv-spill-u"));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_ram_file_system_is_named_and_a_disk_one_is_not() {
    // /dev/shm is tmpfs on Linux hosts that have it.
    let shm = Path::new("/dev/shm");
    let mounts = fs::read_to_string("/proc/self/mounts").unwrap_or_default();
    let shm_is_tmpfs = shm.is_dir()
        && dir::mount_type_in(&mounts, &fs::canonicalize(shm).unwrap()).as_deref() == Some("tmpfs");
    if shm_is_tmpfs {
        assert_eq!(dir::unsuitable_fs(shm).as_deref(), Some("tmpfs"));
        // A path below it that does not exist yet is judged by its ancestor.
        assert_eq!(
            dir::unsuitable_fs(&shm.join("krishiv-not-yet-created/x")).as_deref(),
            Some("tmpfs")
        );
    }
    // The build directory is on a disk (overlay or ext4/xfs): not unsuitable,
    // unless this checkout itself sits on a RAM disk.
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let ty = dir::mount_type_in(&mounts, &fs::canonicalize(here).unwrap());
    if !matches!(ty.as_deref(), Some("tmpfs" | "ramfs"))
        && dir::network_fs_in(&mounts, here).is_none()
    {
        assert_eq!(dir::unsuitable_fs(here), None);
    }
}

/// A relative candidate (a relative `$XDG_CACHE_HOME`, which the XDG spec says to ignore) is never
/// writable: it is not resolved against the working directory.
#[cfg(target_os = "linux")]
#[test]
fn relative_spill_candidate_is_not_writable() {
    assert!(!dir::writable(Path::new("relative/krishiv/spill")));
    assert!(dir::writable(&std::env::temp_dir()));
}

#[test]
fn a_charge_counts_a_file_of_another_format_against_the_cap() {
    let dir = TestDir::new();
    let manager = SpillManager::open(&SpillConfig {
        max_bytes: 100,
        ..dir.config(SpillCodec::None)
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let mut a = scope.charge();
    a.grow(60).unwrap();
    let mut b = scope.charge();
    let err = b.grow(41).unwrap_err();
    assert!(matches!(err, SpillError::CapExceeded { .. }), "{err}");
    assert_eq!((manager.used_bytes(), b.bytes()), (60, 0));
    b.grow(40).unwrap();
    drop(a);
    assert_eq!(manager.used_bytes(), 40);
    scope.cancel().unwrap();
    assert!(matches!(b.grow(1), Err(SpillError::Cancelled)));
    drop(b);
    assert_eq!(manager.used_bytes(), 0);
}
