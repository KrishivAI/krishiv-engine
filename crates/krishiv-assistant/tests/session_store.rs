// SPDX-License-Identifier: Apache-2.0
//! `SessionStore`: who may use the directory, and what happens to the logs in it.

#![expect(clippy::unwrap_used, reason = "test code")]
#![cfg(unix)]

use std::fs;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use krishiv_assistant::SessionStore;
use sarathi::session_log::{Body, Log, LogStore as _, SessionId};
use serde_json::{Map, Value, json};

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

/// A directory only its owner can open, whatever the umask.
fn private_dir() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    set_mode(dir.path(), 0o700);
    dir
}

fn log_file(directory: &Path, session: SessionId) -> PathBuf {
    let sessions = directory.join("sessions");
    sessions.join(session.to_string()).join("log.jsonl")
}

fn facts(value: &Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

fn notes(log: &Log) -> Vec<Value> {
    let bodies = log.entries().iter().map(|e| &e.body);
    bodies
        .filter_map(|body| match body {
            Body::Note { data } => Some(serde_json::from_str(data.as_str()).unwrap()),
            _ => None,
        })
        .collect()
}

/// A new session with one note, which this store no longer holds.
async fn session(store: &SessionStore) -> SessionId {
    let id = store.create(0, None).await.unwrap().session;
    let note = facts(&json!({"engine": "0.5.0"}));
    store.add_note(id, note).await.unwrap();
    store.release(id);
    id
}

#[tokio::test]
async fn a_new_directory_is_for_its_owner_alone_and_keeps_the_sessions() {
    let dir = private_dir();
    let state = dir.path().join("state");
    let directory = state.join("assistant");
    let store = SessionStore::open(&directory).unwrap();
    for made in [&state, &directory, &directory.join("sessions")] {
        assert_eq!(mode(made), 0o700, "{}", made.display());
    }
    let id = session(&store).await;
    drop(store);

    let store = SessionStore::open(&directory).unwrap();
    let loaded = store.load(id).await.unwrap();
    assert_eq!(loaded.recovered, None);
    assert_eq!(
        notes(&loaded.log),
        [json!({"engine": "0.5.0", "krishiv": 1})]
    );
}

#[test]
fn a_directory_under_one_that_others_can_write_to_needs_the_sticky_bit() {
    let dir = private_dir();
    let parent = dir.path().join("shared");
    let directory = parent.join("assistant");
    fs::create_dir(&parent).unwrap();
    fs::create_dir(&directory).unwrap();
    set_mode(&directory, 0o700);
    set_mode(&parent, 0o777);
    let error = SessionStore::open(&directory).unwrap_err().to_string();
    assert!(error.contains("replace"), "{error}");
    set_mode(&parent, 0o1777);
    SessionStore::open(&directory).unwrap();
}

#[tokio::test]
async fn a_directory_others_can_read_keeps_the_sessions_out_of_their_sight() {
    let dir = tempfile::tempdir().unwrap();
    set_mode(dir.path(), 0o755);
    SessionStore::open(dir.path()).unwrap();
    assert_eq!(mode(dir.path()), 0o755);
    assert_eq!(mode(&dir.path().join("sessions")), 0o700);
}

#[test]
fn a_directory_others_can_write_to_is_refused_and_left_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    for open_to in [0o770, 0o702, 0o1777] {
        set_mode(dir.path(), open_to);
        let err = SessionStore::open(dir.path()).unwrap_err();
        assert_eq!(err.error_class().name(), "KRISHIV_ASSISTANT_SESSION_STORE");
        assert_eq!(err.sql_state(), Some("58030"));
        let message = err.to_string();
        assert!(message.contains("written to by other users"), "{message}");
        assert!(message.contains(dir.path().to_str().unwrap()), "{message}");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn a_sessions_directory_others_can_open_or_a_link_in_its_place_is_refused() {
    let dir = private_dir();
    let sessions = dir.path().join("sessions");
    fs::create_dir(&sessions).unwrap();
    set_mode(&sessions, 0o750);
    let message = SessionStore::open(dir.path()).unwrap_err().to_string();
    assert!(message.contains("open to other users"), "{message}");

    fs::remove_dir(&sessions).unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(elsewhere.path(), &sessions).unwrap();
    let message = SessionStore::open(dir.path()).unwrap_err().to_string();
    assert!(message.contains("not a directory"), "{message}");
}

#[test]
fn a_file_in_the_place_of_the_directory_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    fs::write(&file, "mine").unwrap();
    SessionStore::open(&file).unwrap_err();
    assert_eq!(fs::read_to_string(&file).unwrap(), "mine");
}

#[tokio::test]
async fn a_cut_off_last_line_is_dropped_and_the_loss_recorded() {
    let dir = private_dir();
    let store = SessionStore::open(dir.path()).unwrap();
    let id = session(&store).await;
    let path = log_file(dir.path(), id);
    let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(br#"{"seq":2,"seg":0,"kind":"no"#).unwrap();

    let loaded = store.load(id).await.unwrap();
    assert!(loaded.recovered.unwrap().repaired);
    let kept = notes(&loaded.log);
    assert_eq!(kept.len(), 2);
    assert_eq!(kept[0]["engine"], "0.5.0");
    assert_eq!(kept[1]["store"], "torn_tail");
}

#[tokio::test]
async fn a_log_of_a_newer_format_names_both_versions_and_is_not_touched() {
    let dir = private_dir();
    let store = SessionStore::open(dir.path()).unwrap();
    let id = session(&store).await;
    let path = log_file(dir.path(), id);
    let newer =
        fs::read_to_string(&path)
            .unwrap()
            .replacen(r#""sarathi_log":1"#, r#""sarathi_log":99"#, 1);
    fs::write(&path, &newer).unwrap();

    let message = store.load(id).await.unwrap_err().to_string();
    assert!(message.contains("99") && message.contains('1'), "{message}");
    let note = facts(&json!({"engine": "0.5.0"}));
    store.add_note(id, note).await.unwrap_err();
    assert_eq!(fs::read_to_string(&path).unwrap(), newer);
}

#[tokio::test]
async fn a_session_is_listed_and_removed_unless_it_is_in_use() {
    let dir = private_dir();
    let store = SessionStore::open(dir.path()).unwrap();
    let other = SessionStore::open(dir.path()).unwrap();
    fs::write(dir.path().join("sessions/notes.txt"), "mine").unwrap();
    let id = session(&store).await;
    let listed = other.list().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, id);
    let size = fs::metadata(log_file(dir.path(), id)).unwrap().len();
    assert_eq!(listed[0].bytes, size);

    // Loading it takes its lock, also against the store that holds it.
    store.load(id).await.unwrap();
    for by in [&store, &other] {
        let message = by.remove(id).unwrap_err().to_string();
        assert!(message.contains("in use"), "{message}");
    }
    let note = facts(&json!({"engine": "0.5.0"}));
    let refused = other.add_note(id, note).await.unwrap_err();
    assert_eq!(
        refused.error_class().name(),
        "KRISHIV_ASSISTANT_SESSION_STORE"
    );

    assert!(store.release(id));
    assert!(other.remove(id).unwrap());
    assert!(!other.remove(id).unwrap());
    assert!(other.list().unwrap().is_empty());
    // Nothing of the session stays, under its own name or another.
    let left: Vec<_> = fs::read_dir(dir.path().join("sessions"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(left, ["notes.txt"]);
}

#[test]
fn opening_the_store_deletes_what_an_unfinished_removal_left() {
    let dir = private_dir();
    drop(SessionStore::open(dir.path()).unwrap());
    let gone = dir.path().join("sessions/.removed-1");
    fs::create_dir(&gone).unwrap();
    fs::write(gone.join("log.jsonl"), "history").unwrap();
    drop(SessionStore::open(dir.path()).unwrap());
    assert!(!gone.exists());
}

#[tokio::test]
async fn only_sessions_older_than_the_age_are_removed() {
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    let dir = private_dir();
    let store = SessionStore::open(dir.path()).unwrap();
    let (new, old, used) = (
        session(&store).await,
        session(&store).await,
        session(&store).await,
    );
    for (id, days) in [(old, 40), (used, 50)] {
        let path = log_file(dir.path(), id);
        let file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.set_modified(SystemTime::now() - days * DAY).unwrap();
    }
    store.load(used).await.unwrap();
    let order: Vec<_> = store.list().unwrap().iter().map(|s| s.id).collect();
    assert_eq!(order, [used, old, new]);

    assert_eq!(store.remove_older_than(30 * DAY).unwrap(), [old]);
    assert!(store.remove_older_than(Duration::MAX).unwrap().is_empty());
    assert_eq!(store.list().unwrap().len(), 2);
}

#[tokio::test]
async fn a_store_in_memory_keeps_notes_and_has_nothing_on_disk() {
    let store = SessionStore::default();
    let id = session(&store).await;
    let same = store.clone();
    assert_eq!(
        notes(&same.load(id).await.unwrap().log),
        [json!({"engine": "0.5.0", "krishiv": 1})]
    );
    assert!(store.list().unwrap().is_empty());
    assert!(!store.release(id));
    assert!(!store.remove(id).unwrap());
    assert!(store.remove_older_than(Duration::ZERO).unwrap().is_empty());
}
