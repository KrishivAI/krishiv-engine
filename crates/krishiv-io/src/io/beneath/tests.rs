// SPDX-License-Identifier: Apache-2.0
//! `BeneathStore` against a real directory tree: nothing is created, written
//! or deleted outside the anchor, with `openat2` and with the component walk.

use std::os::fd::OwnedFd;
use std::os::unix::fs::symlink;
use std::path::{Path as FsPath, PathBuf};

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{
    GetOptions, MultipartUpload, ObjectStore, ObjectStoreExt as _, PutMultipartOptions, PutOptions,
    PutPayload,
};

use super::{AnchorError, BeneathStore, SETTLE_PASSES, entries_with, is_staging};

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    outside: PathBuf,
}

fn fixture() -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap().join("root");
    let outside = tmp.path().canonicalize().unwrap().join("outside");
    std::fs::create_dir_all(root.join("a")).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("keep"), b"outside").unwrap();
    Fixture {
        _tmp: tmp,
        root,
        outside,
    }
}

/// The anchor for a write to `<root>/a/t`, with either resolution.
fn store(f: &Fixture, components: bool) -> BeneathStore {
    let target = f.root.join("a/t");
    if components {
        BeneathStore::anchor_components(&target).unwrap()
    } else {
        BeneathStore::anchor(&target).unwrap()
    }
}

/// The object path of `rel` below `<root>/a`.
fn obj(f: &Fixture, rel: &str) -> Path {
    obj_in(&f.root.join("a"), rel)
}

fn obj_in(dir: &FsPath, rel: &str) -> Path {
    let mut parts: Vec<String> = dir
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(n) => Some(n.to_str().unwrap().to_owned()),
            _ => None,
        })
        .collect();
    parts.extend(rel.split('/').filter(|s| !s.is_empty()).map(str::to_owned));
    crate::local_object_path(&parts).unwrap()
}

fn tree(dir: &FsPath) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let e = e.unwrap();
            let p = e.path();
            if std::fs::symlink_metadata(&p).unwrap().is_dir() {
                stack.push(p);
            } else {
                out.push((p.clone(), std::fs::read(&p).unwrap_or_default()));
            }
        }
    }
    out.sort();
    out
}

async fn put(s: &BeneathStore, at: &Path, body: &'static [u8]) -> object_store::Result<()> {
    s.put_opts(at, PutPayload::from_static(body), PutOptions::default())
        .await
        .map(|_| ())
}

fn denied<T: std::fmt::Debug>(r: object_store::Result<T>) {
    match r {
        Err(object_store::Error::PermissionDenied { .. }) => {}
        other => panic!("expected PermissionDenied, got {other:?}"),
    }
}

#[tokio::test]
async fn a_put_creates_parents_and_leaves_no_staging_file() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        put(&s, &obj(&f, "t/x/part-0"), b"hello").await.unwrap();
        assert_eq!(
            std::fs::read(f.root.join("a/t/x/part-0")).unwrap(),
            b"hello"
        );
        assert_eq!(tree(&f.root.join("a")).len(), 1, "no staging file is left");
        // Overwrites the same name.
        put(&s, &obj(&f, "t/x/part-0"), b"again").await.unwrap();
        assert_eq!(
            std::fs::read(f.root.join("a/t/x/part-0")).unwrap(),
            b"again"
        );
    }
}

#[tokio::test]
async fn create_mode_publishes_once_and_never_overwrites() {
    let f = fixture();
    let s = store(&f, false);
    let create = || PutOptions {
        mode: object_store::PutMode::Create,
        ..PutOptions::default()
    };
    s.put_opts(
        &obj(&f, "t/log/0"),
        PutPayload::from_static(b"one"),
        create(),
    )
    .await
    .unwrap();
    let e = s
        .put_opts(
            &obj(&f, "t/log/0"),
            PutPayload::from_static(b"two"),
            create(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(e, object_store::Error::AlreadyExists { .. }),
        "{e}"
    );
    assert_eq!(std::fs::read(f.root.join("a/t/log/0")).unwrap(), b"one");
    assert_eq!(
        tree(&f.root.join("a/t/log")).len(),
        1,
        "no staging file is left"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exactly_one_of_many_concurrent_creates_wins() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let at = obj(&f, "t/log/0");
        let mut tasks = Vec::new();
        for i in 0..8_u8 {
            let (s, at) = (s.clone(), at.clone());
            tasks.push(tokio::spawn(async move {
                s.put_opts(
                    &at,
                    PutPayload::from(Bytes::from(vec![i; 16])),
                    PutOptions {
                        mode: object_store::PutMode::Create,
                        ..PutOptions::default()
                    },
                )
                .await
            }));
        }
        let mut wins = 0;
        for t in tasks {
            match t.await.unwrap() {
                Ok(_) => wins += 1,
                Err(object_store::Error::AlreadyExists { .. }) => {}
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(wins, 1, "components = {components}");
        // The file holds one writer's whole body and no staging file is left.
        let body = std::fs::read(f.root.join("a/t/log/0")).unwrap();
        assert_eq!(body.len(), 16);
        assert!(body.iter().all(|b| *b == body[0]));
        assert_eq!(tree(&f.root.join("a/t/log")).len(), 1);
    }
}

#[tokio::test]
async fn ranges_heads_links_and_conditions_read_as_asked() {
    use object_store::GetRange;
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        put(&s, &obj(&f, "t/x"), b"0123456789").await.unwrap();
        let read = |range: Option<GetRange>| {
            let s = s.clone();
            let at = obj(&f, "t/x");
            async move {
                s.get_opts(
                    &at,
                    GetOptions {
                        range,
                        ..GetOptions::default()
                    },
                )
                .await
            }
        };
        for (range, want) in [
            (GetRange::Bounded(2..5), &b"234"[..]),
            (GetRange::Offset(7), b"789"),
            (GetRange::Suffix(4), b"6789"),
        ] {
            let got = read(Some(range)).await.unwrap().bytes().await.unwrap();
            assert_eq!(&got[..], want);
        }
        // A range past the end is cut to it; one that starts beyond it is an error.
        let cut = read(Some(GetRange::Bounded(8..20)))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&cut[..], b"89");
        assert!(read(Some(GetRange::Bounded(11..12))).await.is_err());
        assert!(read(Some(GetRange::Offset(11))).await.is_err());
        // A head request returns the metadata and no bytes.
        let head = s
            .get_opts(
                &obj(&f, "t/x"),
                GetOptions {
                    head: true,
                    ..GetOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(head.meta.size, 10);
        assert!(head.bytes().await.unwrap().is_empty());
        // A condition that fails is refused before any byte is read.
        let e = s
            .get_opts(
                &obj(&f, "t/x"),
                GetOptions {
                    if_match: Some("\"nope\"".to_owned()),
                    ..GetOptions::default()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(e, object_store::Error::Precondition { .. }), "{e}");
        // A link is not followed: its head is the link itself, its body is refused.
        symlink(f.outside.join("keep"), f.root.join("a/t/link")).unwrap();
        let link_head = s
            .get_opts(
                &obj(&f, "t/link"),
                GetOptions {
                    head: true,
                    ..GetOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            link_head.meta.size,
            f.outside.join("keep").as_os_str().len() as u64
        );
        let e = s
            .get_opts(&obj(&f, "t/link"), GetOptions::default())
            .await
            .unwrap_err();
        // Refused as a violation of the anchor, not read through to the file outside.
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "{e}"
        );
        assert!(!format!("{e}").contains("outside"), "{e}");
    }
}

/// A head wants the metadata only: a file that cannot be read can still be headed.
#[tokio::test]
async fn a_head_needs_no_read_permission() {
    use std::os::unix::fs::PermissionsExt;
    let f = fixture();
    let s = store(&f, false);
    put(&s, &obj(&f, "t/x"), b"12345").await.unwrap();
    let file = f.root.join("a/t/x");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000)).unwrap();
    // A superuser reads it anyway; the point is for everyone else.
    let head = s
        .get_opts(
            &obj(&f, "t/x"),
            GetOptions {
                head: true,
                ..GetOptions::default()
            },
        )
        .await;
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(head.unwrap().meta.size, 5);
}

/// A FIFO at the target is an object whose metadata can be read; opening it must not wait for a
/// writer, and it has no body to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fifo_is_headed_without_blocking_and_has_no_body() {
    let f = fixture();
    let s = store(&f, false);
    let path = f.root.join("a/t");
    std::fs::create_dir_all(&path).unwrap();
    let fifo = path.join("pipe");
    // mkfifo through the command (the crate forbids unsafe code).
    let made = std::process::Command::new("mkfifo").arg(&fifo).status();
    if !matches!(made, Ok(st) if st.success()) {
        return;
    }
    let head = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        s.get_opts(
            &obj(&f, "t/pipe"),
            GetOptions {
                head: true,
                ..GetOptions::default()
            },
        ),
    )
    .await
    .expect("a head of a FIFO must not block");
    assert!(head.is_ok(), "{head:?}");
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        s.get_opts(&obj(&f, "t/pipe"), GetOptions::default()),
    )
    .await
    .expect("a body read of a FIFO must not block");
    assert!(matches!(body, Err(object_store::Error::NotFound { .. })));
}

#[tokio::test]
async fn a_conditional_overwrite_without_durable_writes_is_refused() {
    let f = fixture();
    let s = store(&f, false);
    let opts = PutOptions {
        mode: object_store::PutMode::Update(object_store::UpdateVersion {
            e_tag: None,
            version: None,
        }),
        ..PutOptions::default()
    };
    let e = s
        .put_opts(&obj(&f, "t/x"), PutPayload::from_static(b"x"), opts)
        .await
        .unwrap_err();
    assert!(
        matches!(e, object_store::Error::NotImplemented { .. }),
        "{e}"
    );
}

#[tokio::test]
async fn a_copy_is_whole_and_replaces_or_refuses_an_existing_target() {
    for (components, durable) in [(false, false), (true, true)] {
        let f = fixture();
        let mut s = store(&f, components);
        if durable {
            s = s.durable();
        }
        // Larger than one buffer of the copy.
        let body: Vec<u8> = (0..300_000_u32).map(|i| (i % 251) as u8).collect();
        let (from, to) = (obj(&f, "t/x"), obj(&f, "t/deep/y"));
        s.put(&from, body.clone().into()).await.unwrap();
        s.copy(&from, &to).await.unwrap();
        assert_eq!(std::fs::read(f.root.join("a/t/deep/y")).unwrap(), body);
        assert_eq!(std::fs::read(f.root.join("a/t/x")).unwrap(), body);

        put(&s, &from, b"new").await.unwrap();
        let e = s.copy_if_not_exists(&from, &to).await.unwrap_err();
        assert!(
            matches!(e, object_store::Error::AlreadyExists { .. }),
            "{e}"
        );
        assert_eq!(std::fs::read(f.root.join("a/t/deep/y")).unwrap(), body);
        s.copy(&from, &to).await.unwrap();
        assert_eq!(std::fs::read(f.root.join("a/t/deep/y")).unwrap(), b"new");
        s.copy_if_not_exists(&from, &obj(&f, "t/z")).await.unwrap();
        assert_eq!(std::fs::read(f.root.join("a/t/z")).unwrap(), b"new");
        assert_eq!(tree(&f.root.join("a")).len(), 3, "no staging file is left");
    }
}

#[tokio::test]
async fn a_copy_follows_no_link_and_a_missing_source_creates_nothing() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        put(&s, &obj(&f, "t/x"), b"1").await.unwrap();
        symlink(f.outside.join("keep"), f.root.join("a/t/link")).unwrap();
        symlink(&f.outside, f.root.join("a/t/dir")).unwrap();
        let before = tree(&f.outside);
        denied(s.copy(&obj(&f, "t/link"), &obj(&f, "t/y")).await);
        denied(s.copy(&obj(&f, "t/dir/keep"), &obj(&f, "t/y")).await);
        denied(s.copy(&obj(&f, "t/x"), &obj(&f, "t/dir/y")).await);
        // A link in the target's place is replaced itself; its target keeps its bytes.
        s.copy(&obj(&f, "t/x"), &obj(&f, "t/link")).await.unwrap();
        assert_eq!(tree(&f.outside), before);
        let e = s
            .copy(&obj(&f, "t/none"), &obj(&f, "t/new/y"))
            .await
            .unwrap_err();
        assert!(matches!(e, object_store::Error::NotFound { .. }), "{e}");
        assert!(!f.root.join("a/t/new").exists());
        assert!(!f.root.join("a/t/y").exists());
    }
}

#[tokio::test]
async fn a_body_reads_whole_and_a_missing_object_is_not_found() {
    let f = fixture();
    let s = store(&f, false);
    put(&s, &obj(&f, "t/x"), b"hello").await.unwrap();
    let got = s
        .get_opts(&obj(&f, "t/x"), GetOptions::default())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&got[..], b"hello");
    let e = s
        .get_opts(&obj(&f, "t/none"), GetOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(e, object_store::Error::NotFound { .. }), "{e}");
}

#[tokio::test]
async fn multipart_parts_arrive_in_any_order_and_abort_cleans_up() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let at = obj(&f, "t/big");
        let mut up = s
            .put_multipart_opts(&at, PutMultipartOptions::default())
            .await
            .unwrap();
        let p1 = up.put_part(PutPayload::from(Bytes::from_static(b"aaaa")));
        let p2 = up.put_part(PutPayload::from(Bytes::from_static(b"bbbb")));
        // Completed out of order: each part knows its offset.
        p2.await.unwrap();
        p1.await.unwrap();
        up.complete().await.unwrap();
        assert_eq!(std::fs::read(f.root.join("a/t/big")).unwrap(), b"aaaabbbb");
        assert_eq!(tree(&f.root.join("a/t")).len(), 1);

        let mut up = s
            .put_multipart_opts(&obj(&f, "t/gone"), PutMultipartOptions::default())
            .await
            .unwrap();
        up.put_part(PutPayload::from(Bytes::from_static(b"zz")))
            .await
            .unwrap();
        up.abort().await.unwrap();
        assert!(!f.root.join("a/t/gone").exists());
        assert_eq!(
            tree(&f.root.join("a/t")).len(),
            1,
            "the staging file is gone"
        );
        // A finished upload refuses more.
        assert!(up.put_part(PutPayload::from_static(b"q")).await.is_err());
        up.abort().await.unwrap();
    }
}

#[tokio::test]
async fn head_sees_files_not_directories_and_links_as_themselves() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        put(&s, &obj(&f, "t/x"), b"12345").await.unwrap();
        symlink(f.outside.join("keep"), f.root.join("a/t/lnk")).unwrap();
        let head = |rel: &str| {
            let (s, at) = (s.clone(), obj(&f, rel));
            async move {
                s.get_opts(
                    &at,
                    GetOptions {
                        head: true,
                        ..GetOptions::default()
                    },
                )
                .await
            }
        };
        let meta = head("t/x").await.unwrap().meta;
        assert_eq!(meta.size, 5);
        assert!(meta.e_tag.is_some());
        assert!(matches!(
            head("t").await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            head("t/missing").await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            head("nope/x").await,
            Err(object_store::Error::NotFound { .. })
        ));
        // The link's own size (the length of its target path), not the file's.
        let lnk = head("t/lnk").await.unwrap().meta;
        assert_eq!(lnk.size, f.outside.join("keep").as_os_str().len() as u64);
    }
}

#[tokio::test]
async fn deleting_a_link_removes_the_link_only() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        std::fs::create_dir_all(f.root.join("a/t")).unwrap();
        symlink(&f.outside, f.root.join("a/t/dir")).unwrap();
        symlink(f.outside.join("keep"), f.root.join("a/t/file")).unwrap();
        let paths = vec![
            Ok(obj(&f, "t/dir")),
            Ok(obj(&f, "t/file")),
            Ok(obj(&f, "t/nope")),
        ];
        let results: Vec<_> = s
            .delete_stream(futures::stream::iter(paths).boxed())
            .collect()
            .await;
        assert!(results[0].is_ok() && results[1].is_ok());
        assert!(matches!(
            results[2],
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(std::fs::symlink_metadata(f.root.join("a/t/dir")).is_err());
        assert_eq!(std::fs::read(f.outside.join("keep")).unwrap(), b"outside");
    }
}

use futures::StreamExt;

#[tokio::test]
async fn listing_does_not_follow_links_and_skips_staging_files() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        put(&s, &obj(&f, "t/x/deep/part"), b"1").await.unwrap();
        put(&s, &obj(&f, "t/top"), b"22").await.unwrap();
        symlink(&f.outside, f.root.join("a/t/link")).unwrap();
        symlink(&f.outside, f.root.join("a/t/x/link2")).unwrap();
        for staging in [".top#7", "part-00000-job-c000.csv#7"] {
            std::fs::write(f.root.join("a/t").join(staging), b"staging").unwrap();
        }

        let mut listed: Vec<String> = s
            .list(Some(&obj(&f, "t")))
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        listed.sort();
        let rel: Vec<_> = listed
            .iter()
            .map(|p| p.rsplit_once("root/a/").unwrap().1.to_owned())
            .collect();
        // The links are objects of their own; nothing under them is listed.
        assert_eq!(rel, ["t/link", "t/top", "t/x/deep/part", "t/x/link2"]);

        let level = s.list_with_delimiter(Some(&obj(&f, "t"))).await.unwrap();
        let prefixes: Vec<_> = level
            .common_prefixes
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            prefixes.len(),
            1,
            "a link is never a common prefix: {prefixes:?}"
        );
        assert!(prefixes[0].ends_with("t/x"));
        let objects: Vec<_> = level
            .objects
            .iter()
            .map(|m| m.location.to_string())
            .collect();
        assert!(objects.iter().any(|o| o.ends_with("t/link")));
        assert!(objects.iter().any(|o| o.ends_with("t/top")));
        assert_eq!(objects.len(), 2);

        // A missing prefix lists nothing.
        let none: Vec<_> = s
            .list(Some(&obj(&f, "nothing")))
            .try_collect()
            .await
            .unwrap();
        assert!(none.is_empty());
        // The whole anchor.
        let all: Vec<_> = s.list(None).try_collect().await.unwrap();
        assert_eq!(all.len(), 4);
    }
}

#[tokio::test]
async fn a_link_as_an_intermediate_directory_is_denied() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        std::fs::create_dir_all(f.root.join("a/t")).unwrap();
        symlink(&f.outside, f.root.join("a/t/sub")).unwrap();
        let before = tree(&f.outside);
        denied(put(&s, &obj(&f, "t/sub/x"), b"x").await);
        denied(
            s.put_multipart_opts(&obj(&f, "t/sub/y"), PutMultipartOptions::default())
                .await
                .map(|_| ()),
        );
        denied(
            s.get_opts(
                &obj(&f, "t/sub/x"),
                GetOptions {
                    head: true,
                    ..GetOptions::default()
                },
            )
            .await,
        );
        let deleted: Vec<_> = s
            .delete_stream(futures::stream::iter([Ok(obj(&f, "t/sub/keep"))]).boxed())
            .collect()
            .await;
        denied(deleted.into_iter().next().unwrap());
        denied(
            s.list(Some(&obj(&f, "t/sub")))
                .try_collect::<Vec<_>>()
                .await,
        );
        assert_eq!(tree(&f.outside), before);
    }
}

#[tokio::test]
async fn a_link_as_the_final_name_is_replaced_never_written_through() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        std::fs::create_dir_all(f.root.join("a/t")).unwrap();
        symlink(f.outside.join("keep"), f.root.join("a/t/part")).unwrap();
        put(&s, &obj(&f, "t/part"), b"new").await.unwrap();
        assert_eq!(std::fs::read(f.outside.join("keep")).unwrap(), b"outside");
        assert_eq!(std::fs::read(f.root.join("a/t/part")).unwrap(), b"new");
        assert!(
            !std::fs::symlink_metadata(f.root.join("a/t/part"))
                .unwrap()
                .is_symlink()
        );
    }
}

/// A write whose staging file was removed fails; the staging file that a later write to the same name
/// made is another one, and is not published by it.
#[tokio::test]
async fn a_swept_upload_fails_and_never_publishes_the_next_ones_bytes() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let at = obj(&f, "t/part");
        let staged = || -> Vec<PathBuf> {
            let dir = std::fs::read_dir(f.root.join("a/t")).unwrap();
            dir.map(|e| e.unwrap().path()).collect()
        };
        let mut slow = object_store::ObjectStoreExt::put_multipart(&s, &at)
            .await
            .unwrap();
        slow.put_part(bytes::Bytes::from_static(b"slow").into())
            .await
            .unwrap();
        for path in staged() {
            std::fs::remove_file(path).unwrap();
        }
        let mut next = object_store::ObjectStoreExt::put_multipart(&s, &at)
            .await
            .unwrap();
        next.put_part(bytes::Bytes::from_static(b"half").into())
            .await
            .unwrap();
        let e = slow.complete().await.unwrap_err();
        assert!(matches!(e, object_store::Error::Generic { .. }), "{e}");
        assert!(!f.root.join("a/t/part").exists());
        assert_eq!(staged().len(), 1);
        next.complete().await.unwrap();
        assert_eq!(std::fs::read(f.root.join("a/t/part")).unwrap(), b"half");
    }
}

/// The staging name is longer than the file's, and both have to fit in a name of the file system.
#[tokio::test]
async fn a_file_with_a_long_name_is_written() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        for len in [200, 233, 240, 252] {
            let name = "n".repeat(len);
            put(&s, &obj(&f, &format!("t/{name}")), b"new")
                .await
                .unwrap();
            assert_eq!(
                std::fs::read(f.root.join("a/t").join(name)).unwrap(),
                b"new"
            );
        }
        assert_eq!(std::fs::read_dir(f.root.join("a/t")).unwrap().count(), 4);
    }
}

/// However long the name, the staging file has a whole random number: many uploads to it run at once,
/// and none takes the name of an earlier one.
#[test]
fn a_long_name_leaves_the_staging_number_whole() {
    let dir = tempfile::tempdir().unwrap();
    let parent = || OwnedFd::from(std::fs::File::open(dir.path()).unwrap());
    // The second name has a character of two bytes across the cut.
    for name in [
        "n".repeat(255),
        format!("{}{}", "n".repeat(232), "é".repeat(11)),
    ] {
        assert!(name.len() > 252);
        let made: Vec<_> = (0..100)
            .map(|_| super::create_staging(&parent(), &name).unwrap().1)
            .collect();
        let numbers: std::collections::HashSet<&str> = made
            .iter()
            .map(|staging| {
                assert!(staging.len() <= 255 && is_staging(staging), "{staging}");
                staging.split_once('#').unwrap().1
            })
            .collect();
        assert_eq!(numbers.len(), 100);
        assert!(numbers.iter().any(|n| n.len() > 17), "{numbers:?}");
    }
    let e = super::create_staging(&parent(), &"n".repeat(256)).unwrap_err();
    assert_eq!(e, rustix::io::Errno::NAMETOOLONG);
}

#[tokio::test]
async fn a_hard_link_at_the_final_name_keeps_the_outside_file() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        std::fs::create_dir_all(f.root.join("a/t")).unwrap();
        std::fs::hard_link(f.outside.join("keep"), f.root.join("a/t/part")).unwrap();
        put(&s, &obj(&f, "t/part"), b"new").await.unwrap();
        assert_eq!(std::fs::read(f.outside.join("keep")).unwrap(), b"outside");
        assert_eq!(std::fs::read(f.root.join("a/t/part")).unwrap(), b"new");
    }
}

#[tokio::test]
async fn paths_outside_the_anchor_are_denied() {
    let f = fixture();
    let s = store(&f, false);
    let outside = obj_in(&f.outside, "x");
    denied(put(&s, &outside, b"x").await);
    let sibling = obj_in(&f.root, "b/x");
    denied(put(&s, &sibling, b"x").await);
    denied(s.list(Some(&sibling)).try_collect::<Vec<_>>().await);
    // The anchor itself is not an object.
    denied(put(&s, &obj_in(&f.root, "a"), b"x").await);
    assert_eq!(tree(&f.outside).len(), 1);
}

#[test]
fn anchor_is_the_deepest_existing_directory_above_the_target() {
    for components in [false, true] {
        let f = fixture();
        let open = |p: &FsPath| {
            if components {
                BeneathStore::anchor_components(p)
            } else {
                BeneathStore::anchor(p)
            }
        };
        let base = |s: &BeneathStore| s.inner.base.last().cloned();
        // Missing target and parents: the anchor is `a`.
        let s = open(&f.root.join("a/x/y/z")).unwrap();
        assert_eq!(base(&s).as_deref(), Some("a"));
        // An existing directory target: still its parent.
        std::fs::create_dir_all(f.root.join("a/x")).unwrap();
        let s = open(&f.root.join("a/x")).unwrap();
        assert_eq!(base(&s).as_deref(), Some("a"));
        // An existing file target: its parent too.
        std::fs::write(f.root.join("a/file"), b"f").unwrap();
        let s = open(&f.root.join("a/file")).unwrap();
        assert_eq!(base(&s).as_deref(), Some("a"));
        // A file where a directory is needed stops the walk there.
        let e = open(&f.root.join("a/file/sub/t"));
        assert!(matches!(e, Err(AnchorError::Swapped(_))), "{e:?}");
        // A link on an ancestor is a swap.
        symlink(&f.outside, f.root.join("lnk")).unwrap();
        let e = open(&f.root.join("lnk/x/t"));
        assert!(matches!(e, Err(AnchorError::Swapped(_))), "{e:?}");
        // The root's child: the anchor is `/`.
        let s = open(FsPath::new("/zz-no-such-dir")).unwrap();
        assert!(s.inner.base.is_empty());
        // Relative or odd paths are refused.
        assert!(matches!(open(FsPath::new("a/b")), Err(AnchorError::Io(_))));
        assert!(matches!(
            open(FsPath::new("/a/../b")),
            Err(AnchorError::Io(_))
        ));
        // The display names the anchor.
        assert!(
            store(&f, components)
                .to_string()
                .starts_with("BeneathStore(")
        );
    }
}

#[tokio::test]
async fn a_renamed_anchor_keeps_receiving_files_inside_the_root() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        put(&s, &obj(&f, "t/first"), b"1").await.unwrap();
        // The anchor directory is renamed away and a link to an outside
        // directory put in its place.
        std::fs::rename(f.root.join("a"), f.root.join("moved")).unwrap();
        symlink(&f.outside, f.root.join("a")).unwrap();
        let before = tree(&f.outside);
        put(&s, &obj(&f, "t/second"), b"2").await.unwrap();
        assert_eq!(tree(&f.outside), before, "nothing landed outside the root");
        assert_eq!(std::fs::read(f.root.join("moved/t/second")).unwrap(), b"2");
    }
}

#[tokio::test]
async fn a_directory_swapped_for_a_link_during_the_write_is_denied() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        put(&s, &obj(&f, "t/first"), b"1").await.unwrap();
        // `t`, created by the write, becomes a link out of the root.
        std::fs::rename(f.root.join("a/t"), f.root.join("a/t-old")).unwrap();
        symlink(&f.outside, f.root.join("a/t")).unwrap();
        let before = tree(&f.outside);
        denied(put(&s, &obj(&f, "t/second"), b"2").await);
        denied(
            s.put_multipart_opts(&obj(&f, "t/third"), PutMultipartOptions::default())
                .await
                .map(|_| ()),
        );
        assert_eq!(tree(&f.outside), before);
        assert!(
            f.root.join("a/t-old/first").exists(),
            "earlier files stay inside the root"
        );
    }
}

#[test]
fn staging_names_are_recognized() {
    for name in [
        ".a#23",
        ".part-0#1",
        "part-00000-job-c000.snappy.parquet#1",
        "part-00000-job_1-c000.csv#12",
        "part-00000-job.c000.csv#1",
        "part-00000-job_00003.c000.csv#1",
    ] {
        assert!(is_staging(name), "{name}");
    }
    // Data to Spark: the name of no file an engine stages. The text after the first `#` decides,
    // as `LocalFileSystem` reads a name.
    for name in [
        "x#123",
        "part-0#1",
        "part-x-job-c000.csv#1",
        "part-00000-job-cx.csv#1",
        "part--job-c000#1",
        ".a#1#2",
        ".a#b#23",
        ".part-0",
        ".part#",
        ".part#x",
        ".a#1b",
    ] {
        assert!(!is_staging(name), "{name}");
    }
}

#[test]
fn only_a_directory_name_no_object_path_holds_is_refused_up_front() {
    let f = fixture();
    let name = "a\u{1}b";
    std::fs::create_dir_all(f.root.join(name)).unwrap();
    let e = BeneathStore::anchor(&f.root.join(name).join("out"));
    assert!(
        matches!(e, Err(AnchorError::UnsupportedName(ref n)) if n == name),
        "{name}: {e:?}"
    );
    // Names object paths used to percent-encode are kept as they are.
    for name in ["jos\u{e9}", "a~b", "a#b", "a%b", "RUNNER~1"] {
        std::fs::create_dir_all(f.root.join(name)).unwrap();
        BeneathStore::anchor(&f.root.join(name).join("out")).unwrap();
    }
}

// Counts this process's descriptors through procfs, so Linux only; the
// allowance covers tests running beside it under plain `cargo test`, far
// below the 300 a listing that kept every directory open would hold.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_listing_holds_one_descriptor_however_wide_the_tree_is() {
    let f = fixture();
    let s = store(&f, false);
    for i in 0..300 {
        std::fs::create_dir_all(f.root.join(format!("a/t/d{i}/e"))).unwrap();
        std::fs::write(f.root.join(format!("a/t/d{i}/e/f")), b"x").unwrap();
    }
    // A low descriptor limit would fail a listing that keeps every pending
    // directory open; the walk re-opens each directory when its turn comes.
    let before = open_fds();
    let all: Vec<_> = s.list(Some(&obj(&f, "t"))).try_collect().await.unwrap();
    assert_eq!(all.len(), 300);
    assert!(open_fds() <= before + 24, "no descriptor is left open");
}

#[cfg(target_os = "linux")]
fn open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd").map_or(0, Iterator::count)
}

fn names(dir: &FsPath, mut between: impl FnMut()) -> (Vec<String>, usize) {
    let fd: std::os::fd::OwnedFd = std::fs::File::open(dir).unwrap().into();
    let mut calls = 0;
    let listed = entries_with(&fd, || {
        calls += 1;
        between();
    })
    .unwrap();
    let mut out: Vec<String> = listed.into_iter().map(|(n, _)| n).collect();
    out.sort();
    (out, calls)
}

#[test]
fn a_file_replaced_during_a_listing_is_replaced_in_it() {
    // An overwrite lands its new file and then deletes the old one between
    // the read of the names and their `lstat`s: the listing must show the
    // new file, not an empty directory.
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("old"), b"1").unwrap();
    let (listed, calls) = names(tmp.path(), || {
        if tmp.path().join("old").exists() {
            std::fs::write(tmp.path().join("new"), b"2").unwrap();
            std::fs::remove_file(tmp.path().join("old")).unwrap();
        }
    });
    assert_eq!(listed, ["new"]);
    assert_eq!(calls, 2);
}

#[test]
fn a_quiet_listing_reads_the_directory_once() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("a"), b"1").unwrap();
    let (listed, calls) = names(tmp.path(), || {});
    assert_eq!((listed, calls), (vec!["a".to_owned()], 1));
}

#[test]
fn a_directory_that_keeps_changing_is_listed_after_the_last_pass() {
    // Every pass loses its file to a replacement: the listing ends after
    // `SETTLE_PASSES` reads with what the last one found, no error.
    let tmp = tempfile::tempdir().unwrap();
    let mut n = 0;
    std::fs::write(tmp.path().join("f0"), b"1").unwrap();
    let (listed, calls) = names(tmp.path(), || {
        std::fs::write(tmp.path().join(format!("f{}", n + 1)), b"1").unwrap();
        std::fs::remove_file(tmp.path().join(format!("f{n}"))).unwrap();
        n += 1;
    });
    assert_eq!(calls, SETTLE_PASSES);
    assert!(listed.is_empty(), "{listed:?}");
}

#[tokio::test]
async fn an_upload_in_flight_is_staged_under_a_hidden_name() {
    // Spark skips names starting with `.`: a writer killed mid-upload leaves nothing it reads (R1-V-2).
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let mut up = object_store::ObjectStoreExt::put_multipart(&s, &obj(&f, "t/part-0"))
            .await
            .unwrap();
        up.put_part(bytes::Bytes::from_static(b"half").into())
            .await
            .unwrap();
        let names: Vec<String> = std::fs::read_dir(f.root.join("a/t"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(names[0].starts_with(".part-0#"), "{names:?}");
        assert!(is_staging(&names[0]));
    }
}

/// A name no object path holds (a newline) cannot be addressed, but it must not make its
/// siblings unreadable: the listing of the directory skips it and lists the rest, and a name
/// with a `%` is an ordinary name.
#[tokio::test]
async fn an_unaddressable_name_does_not_hide_its_siblings() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components);
        let dir = f.root.join("a/t");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("x.parquet"), b"1").unwrap();
        std::fs::write(dir.join("a%b.parquet"), b"2").unwrap();
        std::fs::write(dir.join("new\nline.parquet"), b"3").unwrap();
        std::fs::create_dir(dir.join("dir\nname")).unwrap();
        std::fs::write(dir.join("dir\nname/y"), b"4").unwrap();
        std::fs::write(dir.join("sub/z"), b"5").unwrap();
        let at = obj(&f, "t");
        let one = s.list_with_delimiter(Some(&at)).await.unwrap();
        let mut objects: Vec<_> = one
            .objects
            .iter()
            .map(|o| o.location.filename().unwrap().to_owned())
            .collect();
        objects.sort();
        assert_eq!(objects, ["a%b.parquet", "x.parquet"], "{components}");
        assert_eq!(one.common_prefixes.len(), 1, "{components}");
        let all: Vec<_> = s.list(Some(&at)).try_collect().await.unwrap();
        assert_eq!(all.len(), 3, "{components}: {all:?}");
        // A name that is not UTF-8 is left out the same way.
        {
            use std::os::unix::ffi::OsStrExt;
            let odd = std::ffi::OsStr::from_bytes(b"bad\xff.parquet");
            if std::fs::write(dir.join(odd), b"6").is_ok() {
                let again = s.list_with_delimiter(Some(&at)).await.unwrap();
                assert_eq!(again.objects.len(), 2, "{components}");
            }
        }
        // The tree walk emits neither the file nor the directory with such a name.
        let tree = s.list_tree(&at).await.unwrap();
        let mut seen: Vec<_> = tree
            .iter()
            .map(|e| e.meta.location.as_ref().to_owned())
            .collect();
        seen.sort();
        assert!(
            seen.iter().all(|p| !p.contains('\n')),
            "{components}: {seen:?}"
        );
        assert!(
            seen.iter().any(|p| p.ends_with("/sub")),
            "{components}: {seen:?}"
        );
    }
}

/// In a durable store, files, their replacements and new directories are written as without it, and a link is refused.
#[tokio::test]
async fn synced_writes_land_like_the_others() {
    for components in [false, true] {
        let f = fixture();
        let s = store(&f, components).durable();
        let at = obj(&f, "t/new/dirs/x");
        put(&s, &at, b"one").await.unwrap();
        put(&s, &at, b"two").await.unwrap();
        let create = PutOptions::from(object_store::PutMode::Create);
        let again = s.put_opts(&at, PutPayload::from_static(b"three"), create.clone());
        assert!(matches!(
            again.await.unwrap_err(),
            object_store::Error::AlreadyExists { .. }
        ));
        let beside = obj(&f, "t/new/dirs/y");
        s.put_opts(&beside, PutPayload::from_static(b"why"), create)
            .await
            .unwrap();
        let mut up = s
            .put_multipart_opts(&obj(&f, "t/big"), PutMultipartOptions::default())
            .await
            .unwrap();
        up.put_part(PutPayload::from_static(b"aaaa")).await.unwrap();
        up.put_part(PutPayload::from_static(b"bb")).await.unwrap();
        up.complete().await.unwrap();
        let t = f.root.join("a/t");
        assert_eq!(
            tree(&t),
            [
                (t.join("big"), b"aaaabb".to_vec()),
                (t.join("new/dirs/x"), b"two".to_vec()),
                (t.join("new/dirs/y"), b"why".to_vec()),
            ]
        );
        symlink(&f.outside, t.join("link")).unwrap();
        denied(put(&s, &obj(&f, "t/link/x"), b"out").await);
        assert_eq!(tree(&f.outside).len(), 1);
    }
}
