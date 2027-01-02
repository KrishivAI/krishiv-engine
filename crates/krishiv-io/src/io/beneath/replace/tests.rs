// SPDX-License-Identifier: Apache-2.0
//! Conditional overwrites: one of many wins, a changed file refuses, and an e-tag never comes back.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use object_store::path::Path;
use object_store::{
    ObjectStore, ObjectStoreExt as _, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, UpdateVersion,
};

use super::super::BeneathStore;

struct Fixture {
    _tmp: tempfile::TempDir,
    base: PathBuf,
    at: Path,
}

fn fixture() -> (Fixture, BeneathStore) {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let at = base.join("t/boundary");
    let at = Path::parse(at.to_str().unwrap().trim_start_matches('/')).unwrap();
    let store = open(&base);
    let f = Fixture {
        _tmp: tmp,
        base,
        at,
    };
    (f, store)
}

/// A store of its own, as another process has.
fn open(base: &std::path::Path) -> BeneathStore {
    BeneathStore::anchor(&base.join("t")).unwrap().durable()
}

impl Fixture {
    fn body(&self) -> Vec<u8> {
        std::fs::read(self.base.join("t/boundary")).unwrap()
    }

    /// The files of the directory, unfinished ones too.
    fn files(&self) -> usize {
        std::fs::read_dir(self.base.join("t")).unwrap().count()
    }
}

async fn write(
    s: &BeneathStore,
    at: &Path,
    body: String,
    mode: PutMode,
) -> object_store::Result<PutResult> {
    s.put_opts(at, PutPayload::from(body), PutOptions::from(mode))
        .await
}

async fn update(
    s: &BeneathStore,
    at: &Path,
    body: &str,
    read: UpdateVersion,
) -> object_store::Result<PutResult> {
    write(s, at, body.to_owned(), PutMode::Update(read)).await
}

fn refused(r: object_store::Result<PutResult>) {
    let e = r.unwrap_err();
    assert!(matches!(e, object_store::Error::Precondition { .. }), "{e}");
}

#[tokio::test]
async fn an_update_needs_the_file_that_was_read() {
    let (f, s) = fixture();
    let nothing = UpdateVersion {
        e_tag: Some("\"1-1-1\"".to_owned()),
        version: None,
    };
    refused(update(&s, &f.at, "0", nothing).await);

    let first = write(&s, &f.at, "1".to_owned(), PutMode::Create)
        .await
        .unwrap();
    // The answer of a write and a read name the file alike.
    assert_eq!(s.head(&f.at).await.unwrap().e_tag, first.e_tag);
    let second = update(&s, &f.at, "2", first.clone().into()).await.unwrap();
    assert_eq!(s.head(&f.at).await.unwrap().e_tag, second.e_tag);
    refused(update(&s, &f.at, "3", first.into()).await);
    let other_store = UpdateVersion {
        e_tag: second.e_tag.clone(),
        version: Some("7".to_owned()),
    };
    refused(update(&s, &f.at, "3", other_store).await);
    let no_tag = UpdateVersion {
        e_tag: None,
        version: None,
    };
    update(&s, &f.at, "3", no_tag).await.unwrap_err();
    assert_eq!(f.body(), b"2");

    s.delete(&f.at).await.unwrap();
    refused(update(&s, &f.at, "3", second.into()).await);
    assert_eq!(f.files(), 0);
}

/// A removal between the check of an update and its rename would come back as the updated file.
#[tokio::test]
async fn a_removal_waits_for_an_update_that_is_under_way() {
    for by_name in [false, true] {
        let (f, s) = fixture();
        write(&s, &f.at, "1".to_owned(), PutMode::Create)
            .await
            .unwrap();
        // What an update holds.
        let held = std::fs::File::open(f.base.join("t")).unwrap();
        held.lock().unwrap();
        let (other, at) = (open(&f.base), f.at.clone());
        let removal = tokio::spawn(async move {
            if by_name {
                other.remove_file(&at).await.map(drop)
            } else {
                other.delete(&at).await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!removal.is_finished(), "{by_name}");
        assert_eq!(f.body(), b"1");
        drop(held);
        removal.await.unwrap().unwrap();
        assert_eq!(f.files(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_update_of_many_is_lost() {
    let (f, s) = fixture();
    write(&s, &f.at, "0".to_owned(), PutMode::Create)
        .await
        .unwrap();
    let at = Arc::new(f.at.clone());
    let mut writers = Vec::new();
    for _ in 0..8 {
        let (s, at) = (open(&f.base), Arc::clone(&at));
        writers.push(tokio::spawn(async move {
            let mut done = 0;
            while done < 10 {
                let read = s.get(&at).await.unwrap();
                let version = UpdateVersion {
                    e_tag: read.meta.e_tag.clone(),
                    version: None,
                };
                let bytes = read.bytes().await.unwrap();
                let n: u32 = std::str::from_utf8(&bytes).unwrap().parse().unwrap();
                match update(&s, &at, &(n + 1).to_string(), version).await {
                    Ok(_) => done += 1,
                    Err(object_store::Error::Precondition { .. }) => {}
                    Err(e) => panic!("{e}"),
                }
            }
        }));
    }
    for w in writers {
        w.await.unwrap();
    }
    assert_eq!(f.body(), b"80");
    assert_eq!(f.files(), 1);
}

#[tokio::test]
async fn a_file_that_replaces_one_from_the_future_is_newer_still() {
    let (f, s) = fixture();
    let first = write(&s, &f.at, "1".to_owned(), PutMode::Create)
        .await
        .unwrap();
    // The clock went back since the file was written.
    let ahead = SystemTime::now() + Duration::from_secs(3_600);
    let file = std::fs::File::options()
        .write(true)
        .open(f.base.join("t/boundary"))
        .unwrap();
    file.set_modified(ahead).unwrap();
    refused(update(&s, &f.at, "2", first.into()).await);

    let mut last = s.head(&f.at).await.unwrap();
    for i in 0..3 {
        let e_tag = match i {
            0 => {
                let read = UpdateVersion {
                    e_tag: last.e_tag.clone(),
                    version: None,
                };
                update(&s, &f.at, "2", read).await.unwrap().e_tag
            }
            1 => {
                write(&s, &f.at, "3".to_owned(), PutMode::Overwrite)
                    .await
                    .unwrap()
                    .e_tag
            }
            _ => {
                let opts = PutMultipartOptions::default();
                let mut upload = s.put_multipart_opts(&f.at, opts).await.unwrap();
                upload
                    .put_part(PutPayload::from_static(b"4"))
                    .await
                    .unwrap();
                upload.complete().await.unwrap().e_tag
            }
        };
        let now = s.head(&f.at).await.unwrap();
        assert_eq!(now.e_tag, e_tag, "write {i}");
        assert!(
            now.last_modified.timestamp_micros() > last.last_modified.timestamp_micros(),
            "write {i}"
        );
        last = now;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_write_that_can_replace_a_file_and_every_delete_waits_for_the_lock() {
    let (f, s) = fixture();
    let first = write(&s, &f.at, "1".to_owned(), PutMode::Create)
        .await
        .unwrap();
    let modes = [
        Some(PutMode::Overwrite),
        Some(PutMode::Update(first.into())),
        None,
    ];
    for mode in modes {
        if f.files() == 0 {
            write(&s, &f.at, "1".to_owned(), PutMode::Create)
                .await
                .unwrap();
        }
        // An update that finds another file answers too, but not before it has the lock.
        let held = std::fs::File::open(f.base.join("t")).unwrap();
        held.lock().unwrap();
        let (s, at) = (s.clone(), f.at.clone());
        let mut waiting = tokio::spawn(async move {
            match mode {
                Some(mode) => write(&s, &at, "2".to_owned(), mode).await.map(drop),
                None => s.delete(&at).await,
            }
        });
        let early = tokio::time::timeout(Duration::from_millis(200), &mut waiting).await;
        assert!(early.is_err(), "answered without the lock");
        drop(held);
        let _ = waiting.await.unwrap();
    }
    assert_eq!(f.files(), 0);
    // A create replaces nothing, so it does not wait.
    let held = std::fs::File::open(f.base.join("t")).unwrap();
    held.lock().unwrap();
    write(&s, &f.at, "1".to_owned(), PutMode::Create)
        .await
        .unwrap();
}
