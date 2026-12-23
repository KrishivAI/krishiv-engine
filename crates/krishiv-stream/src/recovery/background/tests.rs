// SPDX-License-Identifier: Apache-2.0
//! Tests of the background `Full` check.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use krishiv_common::error::{ErrorClass, InternalError};

use super::*;
use crate::manifest::tests::sample;

/// Each snapshot reads `files[handle]`; a file named in `bad` fails as given.
#[derive(Default)]
struct Fake {
    files: BTreeMap<Vec<u8>, Vec<StateFile>>,
    bad: BTreeMap<String, &'static str>,
    read: Mutex<Vec<String>>,
}

fn file(name: &str) -> StateFile {
    StateFile {
        name: name.to_owned(),
        size: 10,
    }
}

impl FullCheckFiles for Fake {
    fn files(
        &self,
        snapshot: &StateSnapshot,
    ) -> impl Future<Output = Result<Vec<StateFile>, VerifyError>> + Send {
        let files = self
            .files
            .get(snapshot.handle.as_ref())
            .cloned()
            .unwrap_or_default();
        async move { Ok(files) }
    }

    fn read_file(&self, file: &StateFile) -> impl Future<Output = Result<(), VerifyError>> + Send {
        if let Ok(mut r) = self.read.lock() {
            r.push(file.name.clone());
        }
        let name = file.name.clone();
        let bad = self.bad.get(&name).copied();
        async move {
            match bad {
                None => Ok(()),
                Some("missing") => Err(VerifyError::Missing { file: name }),
                Some("store") => Err(VerifyError::Store(
                    InternalError {
                        message: "503".to_owned(),
                    }
                    .into(),
                )),
                Some(cause) => Err(VerifyError::Damaged {
                    file: name,
                    cause: cause.to_owned(),
                }),
            }
        }
    }
}

/// `sample()`'s snapshots, keyed by handle, each reading `shared` plus one file of its own.
fn fake(manifest: &Manifest, shared: &[&str]) -> Fake {
    let mut fake = Fake::default();
    for (i, s) in manifest.state.values().flatten().enumerate() {
        let mut files: Vec<_> = shared.iter().map(|n| file(n)).collect();
        files.push(file(&format!("own-{i}")));
        fake.files.insert(s.handle.to_vec(), files);
    }
    fake
}

fn check() -> BackgroundCheck {
    BackgroundCheck {
        restored_from: 7,
        held: BTreeSet::from([5, 6, 7]),
    }
}

#[tokio::test]
async fn the_check_reads_each_file_once_and_passes() {
    let m = sample();
    let fake = fake(&m, &["shared"]);
    let mut verified = VerifiedFiles::default();
    let out = check().run(&fake, &m, &mut verified).await.unwrap();
    assert_eq!(out, BackgroundOutcome::Passed);
    assert_eq!(out.end(true, Some(7)), None);
    let read = fake.read.lock().unwrap().clone();
    assert_eq!(read.iter().filter(|n| *n == "shared").count(), 1);
    assert_eq!(verified.len(), read.len());
    assert!(verified.contains(&file("shared")));
}

#[tokio::test]
async fn three_in_run_retries_before_it_ends_still_read_m_once() {
    // Each attempt is stopped by a retry after one file; the next resumes from what it kept.
    let m = sample();
    let mut fake = fake(&m, &["a", "b", "c"]);
    let mut verified = VerifiedFiles::default();
    for stop_at in ["b", "c", "own-0"] {
        fake.bad = BTreeMap::from([(stop_at.to_owned(), "store")]);
        assert!(check().run(&fake, &m, &mut verified).await.is_err());
    }
    fake.bad.clear();
    let out = check().run(&fake, &m, &mut verified).await.unwrap();
    assert_eq!(out, BackgroundOutcome::Passed);
    // Every file passed once; the three interrupted reads are the only repeats.
    let read = fake.read.lock().unwrap().clone();
    let distinct: BTreeSet<_> = read.iter().cloned().collect();
    assert_eq!(read.len(), distinct.len() + 3);
    assert_eq!(verified.len(), distinct.len());
}

#[tokio::test]
async fn a_bad_or_missing_file_ends_the_generation_as_a_state_read_error_owing_full() {
    let m = sample();
    for (cause, want) in [("block checksum", "block checksum"), ("missing", "missing")] {
        let mut fake = fake(&m, &["shared"]);
        fake.bad.insert("shared".to_owned(), cause);
        let mut verified = VerifiedFiles::default();
        let out = check().run(&fake, &m, &mut verified).await.unwrap();
        assert_eq!(
            out,
            BackgroundOutcome::Bad {
                file: "shared".to_owned(),
                cause: want.to_owned(),
            }
        );
        let end = out.end(true, Some(9)).unwrap();
        assert_eq!(
            end.reason,
            EndReason::StateReadError {
                file: "shared".to_owned(),
                cause: want.to_owned(),
            }
        );
        assert_eq!(
            (end.verify, end.state_removed, end.last_manifest),
            (VerifyOutcome::Pending, true, Some(9))
        );
        assert!(verified.is_empty());
    }
}

#[tokio::test]
async fn a_store_error_is_returned_and_the_hold_stays() {
    let m = sample();
    let mut fake = fake(&m, &["shared"]);
    fake.bad.insert("shared".to_owned(), "store");
    let err = check()
        .run(&fake, &m, &mut VerifiedFiles::default())
        .await
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
    assert!(check().holds(5));
}

#[tokio::test]
async fn a_snapshot_whose_files_cannot_be_listed_is_bad() {
    struct NoList;
    impl FullCheckFiles for NoList {
        async fn files(&self, _: &StateSnapshot) -> Result<Vec<StateFile>, VerifyError> {
            Err(VerifyError::Missing {
                file: "manifest/00001".to_owned(),
            })
        }
        async fn read_file(&self, _: &StateFile) -> Result<(), VerifyError> {
            Ok(())
        }
    }
    let out = check()
        .run(&NoList, &sample(), &mut VerifiedFiles::default())
        .await
        .unwrap();
    assert!(matches!(out, BackgroundOutcome::Bad { cause, .. } if cause == "missing"));
}
