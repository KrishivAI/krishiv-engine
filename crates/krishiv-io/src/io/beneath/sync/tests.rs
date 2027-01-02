// SPDX-License-Identifier: Apache-2.0
//! Durable writes: what is synced, what may be skipped, and that a failed sync is final.

use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path as FsPath, PathBuf};

use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, MultipartUpload, ObjectStore, PutMode, PutMultipartOptions, PutOptions,
    PutPayload,
};

use super::super::{BeneathStore, SyncFailed};

struct Fixture {
    _tmp: tempfile::TempDir,
    /// The anchor: the deepest directory that exists above the target `<base>/t`.
    base: PathBuf,
}

fn fixture() -> (Fixture, BeneathStore) {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap().join("base");
    std::fs::create_dir(&base).unwrap();
    let store = BeneathStore::anchor(&base.join("t")).unwrap().durable();
    (Fixture { _tmp: tmp, base }, store)
}

fn obj(f: &Fixture, rel: &str) -> Path {
    let full = f.base.join(rel);
    Path::parse(full.to_str().unwrap().trim_start_matches('/')).unwrap()
}

async fn create(s: &BeneathStore, at: &Path) -> object_store::Result<()> {
    let opts = PutOptions {
        mode: PutMode::Create,
        ..PutOptions::default()
    };
    s.put_opts(at, PutPayload::from_static(b"x"), opts)
        .await
        .map(drop)
}

fn inode(path: &FsPath) -> u64 {
    std::fs::symlink_metadata(path).unwrap().ino()
}

/// The inodes synced since the last call.
fn synced(s: &BeneathStore) -> Vec<u64> {
    std::mem::take(&mut s.inner.syncs.probe.lock().unwrap().synced)
}

fn fail_next(s: &BeneathStore, path: &FsPath) {
    s.inner.syncs.probe.lock().unwrap().fail = Some(inode(path));
}

fn is_sync_failure(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::Generic { source, .. } if source.is::<SyncFailed>())
}

/// Whether directories here have a time of birth, without which nothing is skipped.
fn has_birth(dir: &FsPath) -> bool {
    cfg!(target_os = "linux") && std::fs::metadata(dir).unwrap().created().is_ok()
}

#[tokio::test]
async fn a_create_syncs_the_file_and_every_directory_up_to_the_anchor() {
    let (f, s) = fixture();
    create(&s, &obj(&f, "t/log/0")).await.unwrap();
    let ino = |rel: &str| inode(&f.base.join(rel));
    let first = synced(&s);
    assert_eq!(first[0], ino("t/log/0"), "the bytes go first");
    let mut dirs = first[1..].to_vec();
    dirs.sort_unstable();
    let mut want = vec![inode(&f.base), ino("t"), ino("t/log")];
    want.sort_unstable();
    assert_eq!(dirs, want);

    // The names of `t` and `log` are on disk now: only the new file's own directory is left.
    create(&s, &obj(&f, "t/log/1")).await.unwrap();
    let second = synced(&s);
    if has_birth(&f.base) {
        assert_eq!(second, [ino("t/log/1"), ino("t/log")]);
    } else {
        assert_eq!(second.len(), 4);
    }
    // A new directory needs its parent once more, and no more than that.
    create(&s, &obj(&f, "t/cuts/0")).await.unwrap();
    let third = synced(&s);
    assert!(third.contains(&ino("t")) && third.contains(&ino("t/cuts")));
    assert_eq!(third.contains(&inode(&f.base)), !has_birth(&f.base));
}

#[tokio::test]
async fn a_directory_removed_and_made_again_is_synced_again() {
    let (f, s) = fixture();
    create(&s, &obj(&f, "t/log/0")).await.unwrap();
    std::fs::remove_dir_all(f.base.join("t/log")).unwrap();
    synced(&s);
    create(&s, &obj(&f, "t/log/0")).await.unwrap();
    assert!(synced(&s).contains(&inode(&f.base.join("t"))));
}

#[tokio::test]
async fn a_store_that_is_not_durable_syncs_nothing() {
    let (f, s) = fixture();
    let plain = BeneathStore::anchor(&f.base.join("t")).unwrap();
    create(&plain, &obj(&f, "t/log/0")).await.unwrap();
    assert_eq!(synced(&plain), [0_u64; 0]);
    // The durable form shares the anchor and what is known of it.
    create(&plain.durable(), &obj(&f, "t/log/1")).await.unwrap();
    assert!(!synced(&plain).is_empty());
    drop(s);
}

#[tokio::test]
async fn a_failed_sync_and_a_link_on_the_path_are_final_and_a_missing_file_is_not() {
    let (f, s) = fixture();
    std::fs::create_dir_all(f.base.join("t/log")).unwrap();
    symlink(f.base.join("t"), f.base.join("t/link")).unwrap();
    let file = obj(&f, "t/log/0");
    let missing = s.get_opts(&file, GetOptions::default()).await;
    assert!(!BeneathStore::is_final_error(&missing.unwrap_err()));
    let file = obj(&f, "t/link/log/0");
    let linked = s.get_opts(&file, GetOptions::default()).await.unwrap_err();
    assert!(BeneathStore::is_final_error(&linked), "{linked}");
    let wrapped = object_store::Error::Generic {
        store: "test",
        source: Box::new(linked),
    };
    assert!(BeneathStore::is_final_error(&wrapped));
    fail_next(&s, &f.base.join("t/log"));
    let failed = create(&s, &obj(&f, "t/log/1")).await.unwrap_err();
    assert!(BeneathStore::is_final_error(&failed), "{failed}");
}

#[tokio::test]
async fn a_directory_sync_that_fails_after_the_link_is_final() {
    for broken in ["", "t", "t/log"] {
        let (f, s) = fixture();
        std::fs::create_dir_all(f.base.join("t/log")).unwrap();
        fail_next(&s, &f.base.join(broken));
        let at = obj(&f, "t/log/0");
        let e = create(&s, &at).await.unwrap_err();
        assert!(is_sync_failure(&e), "{broken}: {e}");
        // The name is there, which is exactly why it may not be answered "already exists".
        assert!(f.base.join("t/log/0").exists());
        for next in [&at, &obj(&f, "t/other")] {
            let e = create(&s, next).await.unwrap_err();
            assert!(is_sync_failure(&e), "{broken}: {e}");
        }
        assert!(!f.base.join("t/other").exists());
        assert!(is_sync_failure(
            &s.sync_dirs(vec![obj(&f, "t")]).await.unwrap_err()
        ));
    }
}

#[tokio::test]
async fn a_file_sync_that_fails_leaves_no_name() {
    let (f, s) = fixture();
    let at = obj(&f, "t/big");
    let mut upload = s
        .put_multipart_opts(&at, PutMultipartOptions::default())
        .await
        .unwrap();
    upload
        .put_part(PutPayload::from_static(b"part"))
        .await
        .unwrap();
    let staging = std::fs::read_dir(f.base.join("t")).unwrap().next();
    fail_next(&s, &staging.unwrap().unwrap().path());
    assert!(is_sync_failure(&upload.complete().await.unwrap_err()));
    assert_eq!(std::fs::read_dir(f.base.join("t")).unwrap().count(), 0);
}

#[tokio::test]
async fn an_upload_is_synced_as_a_create_is() {
    let (f, s) = fixture();
    let mut upload = s
        .put_multipart_opts(&obj(&f, "t/big"), PutMultipartOptions::default())
        .await
        .unwrap();
    upload
        .put_part(PutPayload::from_static(b"part"))
        .await
        .unwrap();
    assert_eq!(synced(&s), [0_u64; 0]);
    upload.complete().await.unwrap();
    let got = synced(&s);
    assert_eq!(got[0], inode(&f.base.join("t/big")));
    assert!(got.contains(&inode(&f.base.join("t"))) && got.contains(&inode(&f.base)));
}

#[tokio::test]
async fn already_exists_is_answered_after_the_directories_are_synced() {
    let (f, s) = fixture();
    // Left by a process that stopped between the link and its directory syncs.
    std::fs::create_dir_all(f.base.join("t/log")).unwrap();
    std::fs::write(f.base.join("t/log/0"), b"x").unwrap();
    let at = obj(&f, "t/log/0");
    let e = create(&s, &at).await.unwrap_err();
    assert!(
        matches!(e, object_store::Error::AlreadyExists { .. }),
        "{e}"
    );
    let got = synced(&s);
    for dir in ["", "t", "t/log"] {
        assert!(got.contains(&inode(&f.base.join(dir))), "{dir}");
    }
    // If that sync fails, the answer is the failure.
    fail_next(&s, &f.base.join("t/log"));
    assert!(is_sync_failure(&create(&s, &at).await.unwrap_err()));
}

#[tokio::test]
async fn found_directories_are_synced_once_a_call_and_never_skipped() {
    let (f, s) = fixture();
    create(&s, &obj(&f, "t/log/0")).await.unwrap();
    create(&s, &obj(&f, "t/cuts/0")).await.unwrap();
    synced(&s);
    let mut want: Vec<u64> = ["", "t", "t/log", "t/cuts"]
        .iter()
        .map(|d| inode(&f.base.join(d)))
        .collect();
    want.sort_unstable();
    for _ in 0..2 {
        s.sync_dirs(vec![obj(&f, "t/log"), obj(&f, "t/cuts")])
            .await
            .unwrap();
        let mut got = synced(&s);
        got.sort_unstable();
        assert_eq!(got, want);
    }
    let e = s.sync_dirs(vec![obj(&f, "t/none")]).await.unwrap_err();
    assert!(matches!(e, object_store::Error::NotFound { .. }), "{e}");
    assert!(!f.base.join("t/none").exists());

    s.make_dir_synced(&obj(&f, "t/state/g1")).await.unwrap();
    assert!(synced(&s).contains(&inode(&f.base.join("t/state/g1"))));
}

#[tokio::test]
async fn the_directories_above_the_anchor_are_synced_up_to_the_root() {
    let (f, s) = fixture();
    s.sync_above().await.unwrap();
    let got = synced(&s);
    for dir in f.base.ancestors() {
        // One that may be neither read nor written is left out.
        if std::fs::read_dir(dir).is_ok() {
            assert!(got.contains(&inode(dir)), "{}", dir.display());
        }
    }
    fail_next(&s, f.base.parent().unwrap());
    assert!(is_sync_failure(&s.sync_above().await.unwrap_err()));
}

#[tokio::test]
async fn a_found_file_is_synced_with_every_directory_above_it() {
    let (f, s) = fixture();
    create(&s, &obj(&f, "t/log/0")).await.unwrap();
    synced(&s);
    // Another process's store: it has synced nothing yet, and the second call skips nothing.
    let s = BeneathStore::anchor(&f.base.join("t")).unwrap();
    for _ in 0..2 {
        s.sync_file(&obj(&f, "t/log/0")).await.unwrap();
        let got = synced(&s);
        assert_eq!(got[0], inode(&f.base.join("t/log/0")), "the bytes go first");
        for dir in f.base.join("t/log").ancestors() {
            if std::fs::read_dir(dir).is_ok() {
                assert!(got.contains(&inode(dir)), "{}", dir.display());
            }
        }
    }
    let e = s.sync_file(&obj(&f, "t/log/1")).await.unwrap_err();
    assert!(matches!(e, object_store::Error::NotFound { .. }), "{e}");
    symlink(f.base.join("t/log/0"), f.base.join("t/log/link")).unwrap();
    for not_a_file in ["t/log/link", "t/log"] {
        let e = s.sync_file(&obj(&f, not_a_file)).await.unwrap_err();
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "{e}"
        );
    }
    assert!(synced(&s).is_empty(), "a refused call syncs nothing");
    fail_next(&s, &f.base.join("t/log/0"));
    let e = s.sync_file(&obj(&f, "t/log/0")).await.unwrap_err();
    assert!(is_sync_failure(&e), "{e}");
}

#[tokio::test]
async fn a_directory_that_can_be_written_but_not_read_fails_before_there_is_a_name() {
    let (f, s) = fixture();
    let dir = f.base.join("t");
    std::fs::create_dir(&dir).unwrap();
    let mode = |m| std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(m)).unwrap();
    mode(0o300);
    if std::fs::read_dir(&dir).is_ok() {
        return; // a user that may read everything
    }
    let created = create(&s, &obj(&f, "t/0")).await;
    // Neither: this user made no name in it, so a directory below it syncs without it.
    mode(0o700);
    std::fs::create_dir(dir.join("log")).unwrap();
    mode(0o100);
    synced(&s);
    let below = create(&s, &obj(&f, "t/log/0")).await;
    mode(0o700);
    let e = created.unwrap_err();
    assert!(
        matches!(e, object_store::Error::PermissionDenied { .. }),
        "{e}"
    );
    assert!(!dir.join("0").exists());
    below.unwrap();
    assert!(!synced(&s).contains(&inode(&dir)));
}

#[tokio::test]
async fn nothing_is_made_or_synced_through_a_link() {
    let (f, s) = fixture();
    let outside = f.base.parent().unwrap().join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::create_dir(f.base.join("t")).unwrap();
    symlink(&outside, f.base.join("t/state")).unwrap();
    let denied = |r: object_store::Result<()>| {
        let e = r.unwrap_err();
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "{e}"
        );
    };
    denied(create(&s, &obj(&f, "t/state/0")).await);
    denied(s.make_dir_synced(&obj(&f, "t/state/g1")).await);
    denied(s.sync_dirs(vec![obj(&f, "t/state")]).await);
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
    assert!(!synced(&s).contains(&inode(&outside)));
}

#[tokio::test]
async fn found_files_are_synced_without_their_directories() {
    let (f, s) = fixture();
    create(&s, &obj(&f, "t/log/0")).await.unwrap();
    create(&s, &obj(&f, "t/log/1")).await.unwrap();
    synced(&s);
    let files = ["t/log/0", "t/log/gone", "t/none/0", "t/log/1"];
    s.sync_files(files.map(|rel| obj(&f, rel)).to_vec())
        .await
        .unwrap();
    let ino = |rel: &str| inode(&f.base.join(rel));
    assert_eq!(synced(&s), [ino("t/log/0"), ino("t/log/1")]);

    symlink(f.base.join("t/log/0"), f.base.join("t/log/link")).unwrap();
    for not_a_file in ["t/log/link", "t/log"] {
        let e = s.sync_files(vec![obj(&f, not_a_file)]).await.unwrap_err();
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "{not_a_file}: {e}"
        );
    }
    fail_next(&s, &f.base.join("t/log/1"));
    let e = s.sync_files(vec![obj(&f, "t/log/1")]).await.unwrap_err();
    assert!(is_sync_failure(&e));
    assert!(is_sync_failure(
        &s.sync_files(Vec::new()).await.unwrap_err()
    ));
}

#[tokio::test]
async fn a_range_reads_only_its_bytes() {
    let (f, s) = fixture();
    std::fs::create_dir(f.base.join("t")).unwrap();
    // 1 TiB without blocks: read whole, it would not fit in memory.
    let size = 1_u64 << 40;
    let file = std::fs::File::create(f.base.join("t/big")).unwrap();
    if file.set_len(size).is_err() {
        return; // a file system without files of that size
    }
    std::os::unix::fs::FileExt::write_all_at(&file, b"tail", size - 4).unwrap();
    for range in [
        GetRange::Bounded(size - 4..size),
        GetRange::Offset(size - 4),
        GetRange::Suffix(4),
    ] {
        let opts = GetOptions {
            range: Some(range),
            ..GetOptions::default()
        };
        let got = s.get_opts(&obj(&f, "t/big"), opts).await.unwrap();
        assert_eq!((got.range.clone(), got.meta.size), (size - 4..size, size));
        assert_eq!(&got.bytes().await.unwrap()[..], b"tail");
    }
}
