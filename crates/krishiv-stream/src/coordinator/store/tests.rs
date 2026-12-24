// SPDX-License-Identifier: Apache-2.0
//! T15 (S2 §6): landed, lost and late creates; a create of ours that landed is `Created` (R13).

use super::*;

const PATH: &str = "epochs/3.json";

fn ours() -> Vec<u8> {
    b"{\"writer\":\"a\"}\nrecord".to_vec()
}

fn theirs() -> Vec<u8> {
    b"{\"writer\":\"b\"}\nrecord".to_vec()
}

#[tokio::test]
async fn a_create_on_an_empty_path_is_created_and_a_second_writer_finds_it() {
    let store = MemoryCheckpointStore::new();
    assert!(matches!(
        create(&store, PATH, &ours()).await,
        CreateOutcome::Created
    ));
    assert!(matches!(
        create(&store, PATH, &theirs()).await,
        CreateOutcome::AlreadyExists
    ));
    assert_eq!(store.get(PATH), Some(ours()));
}

#[tokio::test]
async fn a_landed_create_that_failed_is_ours_on_retry_and_not_another_writers() {
    let store = MemoryCheckpointStore::new();
    store.inject(PATH, PutFault::LandedThenFailed);
    assert!(matches!(
        create(&store, PATH, &ours()).await,
        CreateOutcome::Unknown(_)
    ));
    // The retry is answered "exists" and reads back identical bytes: its own create.
    assert!(matches!(
        create(&store, PATH, &ours()).await,
        CreateOutcome::Created
    ));
    assert!(matches!(
        create(&store, PATH, &theirs()).await,
        CreateOutcome::AlreadyExists
    ));
}

#[tokio::test]
async fn a_lost_create_leaves_the_path_free() {
    let store = MemoryCheckpointStore::new();
    store.inject(PATH, PutFault::Lost);
    let CreateOutcome::Unknown(e) = create(&store, PATH, &ours()).await else {
        panic!("a lost put is unknown");
    };
    assert!(e.to_string().contains("injected lost put"), "{e}");
    assert_eq!(store.get(PATH), None);
    assert!(matches!(
        create(&store, PATH, &theirs()).await,
        CreateOutcome::Created
    ));
}

#[tokio::test]
async fn a_late_create_lands_only_while_the_path_is_free() {
    // Late, then landed before the next writer: the next writer finds it.
    let store = MemoryCheckpointStore::new();
    store.inject(PATH, PutFault::Late);
    assert!(matches!(
        create(&store, PATH, &ours()).await,
        CreateOutcome::Unknown(_)
    ));
    assert_eq!(store.get(PATH), None);
    store.land_late();
    assert!(matches!(
        create(&store, PATH, &theirs()).await,
        CreateOutcome::AlreadyExists
    ));
    assert_eq!(store.get(PATH), Some(ours()));

    // Late, and the next writer comes first: the late put lands nothing.
    let store = MemoryCheckpointStore::new();
    store.inject(PATH, PutFault::Late);
    assert!(matches!(
        create(&store, PATH, &ours()).await,
        CreateOutcome::Unknown(_)
    ));
    assert!(matches!(
        create(&store, PATH, &theirs()).await,
        CreateOutcome::Created
    ));
    store.land_late();
    assert_eq!(store.get(PATH), Some(theirs()));
}

#[tokio::test]
async fn faults_apply_in_order_to_their_path_only() {
    let store = MemoryCheckpointStore::new();
    store.inject(PATH, PutFault::Lost);
    store.inject(PATH, PutFault::Lost);
    assert!(matches!(
        create(&store, "epochs/4.json", &ours()).await,
        CreateOutcome::Created
    ));
    for _ in 0..2 {
        assert!(matches!(
            create(&store, PATH, &ours()).await,
            CreateOutcome::Unknown(_)
        ));
    }
    assert!(matches!(
        create(&store, PATH, &ours()).await,
        CreateOutcome::Created
    ));
}

#[tokio::test]
async fn list_returns_the_paths_under_a_prefix_sorted() {
    let store = MemoryCheckpointStore::new();
    for path in ["manifests/2.json", "epochs/10.json", "epochs/1.json"] {
        assert!(matches!(
            create(&store, path, b"x").await,
            CreateOutcome::Created
        ));
    }
    assert_eq!(
        store.list("epochs/").await.unwrap(),
        vec!["epochs/1.json".to_owned(), "epochs/10.json".to_owned()]
    );
    assert_eq!(store.read("cuts/1.json").await.unwrap(), None);
}

/// A store whose put says "exists" and whose read fails or finds nothing.
struct Flaky {
    read: Option<Option<Vec<u8>>>,
}

impl CheckpointStore for Flaky {
    fn put_if_absent<'a>(
        &'a self,
        _: &'a str,
        _: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        Box::pin(async { Ok(PutOutcome::Exists) })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        let read = self.read.clone();
        Box::pin(async move {
            read.ok_or_else(|| {
                InternalError {
                    message: "read failed".into(),
                }
                .into()
            })
        })
    }

    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn a_read_back_that_fails_or_finds_nothing_is_unknown() {
    let CreateOutcome::Unknown(e) = create(&Flaky { read: None }, PATH, &ours()).await else {
        panic!("a failed read-back is unknown");
    };
    assert!(e.to_string().contains("read failed"), "{e}");
    let CreateOutcome::Unknown(e) = create(&Flaky { read: Some(None) }, PATH, &ours()).await else {
        panic!("a file gone at read-back is unknown");
    };
    assert!(e.to_string().contains("gone at read-back"), "{e}");
    assert!(Flaky { read: None }.list("").await.unwrap().is_empty());
    Flaky { read: None }.delete(PATH).await.unwrap();
}

#[tokio::test]
async fn delete_removes_the_file_an_absent_one_is_no_error_and_a_fault_keeps_it() {
    let store = MemoryCheckpointStore::new();
    assert!(matches!(
        create(&store, PATH, &ours()).await,
        CreateOutcome::Created
    ));
    store.fail_delete(PATH);
    let err = store.delete(PATH).await.unwrap_err();
    assert!(err.to_string().contains("failed delete"), "{err}");
    assert_eq!(store.get(PATH), Some(ours()));
    store.heal_delete(PATH);
    store.delete(PATH).await.unwrap();
    assert_eq!(store.get(PATH), None);
    store.delete(PATH).await.unwrap();
}
