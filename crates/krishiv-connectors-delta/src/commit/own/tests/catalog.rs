// SPDX-License-Identifier: Apache-2.0
//! What [`CatalogLog`] makes of each answer of a catalog, on a catalog kept in memory and a table
//! on a real directory.

use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};

use super::*;
use crate::commit::hook_store::HookStore;
use crate::commit::own::{
    Answer, CatalogCommitter, CatalogLog, LogStore, OwnPut, Put, RatifiedCommit, Reply, Sent,
};

/// What the catalog does with one send, instead of the plain rule.
#[derive(Debug)]
enum Step {
    /// The commit is taken, and the answer is lost.
    LostAfter,
    /// Nothing happens, and there is no clear answer.
    LostBefore,
    PublishFirst,
    Throttle,
    /// Throttled, and the query is cancelled meanwhile.
    ThrottleAndCancel(Arc<CancellationToken>),
    Refuse,
}

#[derive(Debug, Default)]
struct State {
    steps: VecDeque<Step>,
    held: Vec<RatifiedCommit>,
    sent: Vec<RatifiedCommit>,
    published: Vec<u64>,
    latest: u64,
}

/// A catalog by the plain rule: a commit is taken when its version is the next one.
#[derive(Debug, Default)]
struct Catalog(Mutex<State>);

fn error(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

impl Catalog {
    fn at(latest: u64, steps: impl IntoIterator<Item = Step>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(State {
            steps: steps.into_iter().collect(),
            latest,
            ..State::default()
        })))
    }

    fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self.0.lock().unwrap())
    }

    fn names(&self) -> Vec<String> {
        self.with(|s| s.sent.iter().map(|c| c.file_name.clone()).collect())
    }
}

impl State {
    fn take(&mut self, commit: &RatifiedCommit) -> Answer {
        if commit.version != self.latest + 1 {
            return Answer::VersionExists;
        }
        self.latest = commit.version;
        self.held.push(commit.clone());
        Answer::Accepted
    }
}

impl CatalogCommitter for Catalog {
    fn add<'a>(&'a self, commit: &'a RatifiedCommit) -> Reply<'a, Answer> {
        Box::pin(async move {
            self.with(|s| {
                s.sent.push(commit.clone());
                match s.steps.pop_front() {
                    None => s.take(commit),
                    Some(Step::LostAfter) => {
                        s.take(commit);
                        Answer::Unknown(error("no answer"))
                    }
                    Some(Step::LostBefore) => Answer::Unknown(error("no answer")),
                    Some(Step::PublishFirst) => Answer::PublishFirst(error("publish first")),
                    Some(Step::Throttle) => Answer::Throttled(error("slow down")),
                    Some(Step::ThrottleAndCancel(cancel)) => {
                        cancel.cancel();
                        Answer::Throttled(error("slow down"))
                    }
                    Some(Step::Refuse) => Answer::Refused(error("not allowed")),
                }
            })
        })
    }

    fn unpublished(&self) -> Reply<'_, Result<Vec<RatifiedCommit>, KrishivError>> {
        // Newest first: the order must not matter.
        Box::pin(async { Ok(self.with(|s| s.held.iter().rev().cloned().collect())) })
    }

    fn published(&self, version: u64) -> Reply<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            self.with(|s| {
                s.published.push(version);
                s.held.retain(|c| c.version > version);
            });
            Ok(())
        })
    }
}

/// A commit file of write id `id`.
fn commit(id: &str) -> Bytes {
    let info = json!({"commitInfo": {"inCommitTimestamp": 1_234, "tags": {"krishiv.writeId": id}}});
    Bytes::from(format!("{info}\n{{\"add\":{{}}}}\n"))
}

impl Env {
    fn latest(&self) -> u64 {
        self.snapshot().version()
    }

    fn logged(&self, version: u64) -> Option<Vec<u8>> {
        std::fs::read(self.log.join(format!("{version:020}.json"))).ok()
    }

    /// The names in `_staged_commits`, sorted.
    fn staged(&self) -> Vec<String> {
        let Ok(dir) = std::fs::read_dir(self.log.join("_staged_commits")) else {
            return Vec::new();
        };
        let mut names: Vec<String> = dir
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn with_log<T: Send + 'static>(
        &self,
        catalog: &Arc<Catalog>,
        f: impl FnOnce(&CatalogLog<'_>) -> T + Send + 'static,
    ) -> T {
        let catalog = Arc::clone(catalog);
        self.on_pool(move |e| {
            f(&CatalogLog::new(e, "t", &*catalog).with_wait(Duration::from_millis(1)))
        })
    }

    fn put(&self, catalog: &Arc<Catalog>, version: u64, id: &str) -> Result<Put, KrishivError> {
        let bytes = commit(id);
        self.with_log(catalog, move |log| log.put(version, bytes))
    }

    fn send(&self, catalog: &Arc<Catalog>, version: u64, id: &str) -> Result<Sent, KrishivError> {
        let id = id.to_owned();
        self.with_log(catalog, move |log| {
            OwnPut::new(version, &id, commit(&id)).send(log)
        })
    }

    /// A staged file `name` with `bytes`, and the catalog's record of it.
    fn stage(&self, version: u64, name: &str, bytes: &Bytes) -> RatifiedCommit {
        let dir = self.log.join("_staged_commits");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), bytes).unwrap();
        ratified(version, name)
    }
}

/// `CatalogLog::publish` for any lifetime of the log, which the method's path is not.
fn make_up(log: &CatalogLog<'_>) -> Result<(), KrishivError> {
    log.publish()
}

fn ratified(version: u64, name: &str) -> RatifiedCommit {
    RatifiedCommit {
        version,
        file_name: name.to_owned(),
        size: 1,
        modified_ms: 1,
        timestamp_ms: 1,
    }
}

fn name(version: u64, unique: &str) -> String {
    format!("{version:020}.{unique}.json")
}

#[test]
fn an_accepted_commit_is_published_and_reported() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, []);
    assert!(matches!(env.put(&catalog, v, "w"), Ok(Put::Written)));
    assert_eq!(env.logged(v).unwrap(), commit("w"));
    assert_eq!(env.staged(), catalog.names(), "the staged file stays");
    catalog.with(|s| {
        assert_eq!(s.published, [v]);
        let sent = &s.sent[0];
        assert_eq!((sent.version, sent.timestamp_ms), (v, 1_234));
        assert_eq!(sent.size, commit("w").len() as u64);
        assert!(sent.modified_ms > 1_600_000_000_000, "{sent:?}");
    });
}

#[test]
fn a_failed_publish_keeps_the_commit_and_the_next_one_makes_it_up() {
    let store = HookStore::new(Arc::new(crate::TestLocalStore::new()));
    let env = Env::on("partitioned", Arc::clone(&store) as _);
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, []);
    store.on_put(&format!("_delta_log/{v:020}.json"), false, || {});
    assert!(matches!(env.put(&catalog, v, "a"), Ok(Put::Written)));
    assert!(env.logged(v).is_none());
    catalog.with(|s| assert!(s.published.is_empty()));
    let read = env.with_log(&catalog, move |log| log.read(v)).unwrap();
    assert_eq!(read, Some(commit("a")), "read from its staged file");

    assert!(matches!(env.put(&catalog, v + 1, "b"), Ok(Put::Written)));
    assert_eq!(env.logged(v).unwrap(), commit("a"));
    assert_eq!(env.logged(v + 1).unwrap(), commit("b"));
    catalog.with(|s| assert_eq!(s.published, [v + 1]));
}

#[test]
fn of_two_writers_of_a_version_one_wins() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, []);
    assert!(matches!(
        env.send(&catalog, v, "a"),
        Ok(Sent::Landed { .. })
    ));
    assert!(matches!(env.send(&catalog, v, "b"), Ok(Sent::Lost)));
    assert_eq!(env.logged(v).unwrap(), commit("a"));
}

#[test]
fn a_lost_answer_is_settled_by_the_catalog_s_list() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, [Step::LostAfter]);
    assert!(matches!(
        env.send(&catalog, v, "w"),
        Ok(Sent::Landed { .. })
    ));
    assert!(env.logged(v).is_none(), "nobody published it yet");
}

#[test]
fn a_resend_uses_the_same_staged_file() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, [Step::LostBefore]);
    let (first, second) = env.with_log(&catalog, move |log| {
        let bytes = commit("w");
        let mut put = OwnPut::new(v, "w", bytes);
        (put.send(log), put.send(log))
    });
    assert!(matches!(first, Ok(Sent::Unresolved(_))), "{first:?}");
    assert!(matches!(second, Ok(Sent::Landed { .. })), "{second:?}");
    let names = catalog.names();
    assert_eq!(names.len(), 2);
    assert_eq!(names[0], names[1]);
    assert_eq!(env.staged().len(), 1);
}

#[test]
fn a_full_catalog_is_published_first() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v, [Step::PublishFirst]);
    let held = env.stage(v, &name(v, "a"), &commit("a"));
    catalog.with(|s| s.held.push(held));
    assert!(matches!(env.put(&catalog, v + 1, "b"), Ok(Put::Written)));
    catalog.with(|s| assert_eq!(s.published, [v, v + 1]));
}

#[test]
fn a_throttled_commit_is_sent_again_and_at_last_given_up() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, [Step::Throttle, Step::Throttle]);
    assert!(matches!(env.put(&catalog, v, "w"), Ok(Put::Written)));
    assert_eq!(catalog.names().len(), 3);

    let catalog = Catalog::at(v, std::iter::repeat_with(|| Step::Throttle).take(9));
    let gave_up = env.put(&catalog, v + 1, "w").unwrap_err();
    assert!(gave_up.to_string().contains("slow down"), "{gave_up}");
    assert_eq!(catalog.names().len(), 5);
}

#[test]
fn a_cancelled_wait_ends_the_put() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, [Step::ThrottleAndCancel(Arc::clone(&env.cancel))]);
    let e = env.put(&catalog, v, "w").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::OperationCanceled);
    assert_eq!(catalog.names().len(), 1);
}

#[test]
fn a_refused_commit_is_an_error_unless_an_earlier_send_was_unclear() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, [Step::Refuse]);
    let e = env.send(&catalog, v, "w").unwrap_err();
    assert!(e.to_string().contains("not allowed"), "{e}");
    assert!(env.logged(v).is_none());

    let catalog = Catalog::at(v - 1, [Step::LostAfter, Step::Refuse]);
    let second = env.with_log(&catalog, move |log| {
        let bytes = commit("w");
        assert!(matches!(log.put(v, bytes.clone()), Ok(Put::Unknown(_))));
        // The unclear send landed: the refusal of the second says nothing about it.
        let refused = log.put(v, bytes);
        (refused.is_err(), log.read(v))
    });
    assert!(second.0);
    assert_eq!(second.1.unwrap(), Some(commit("w")));
}

#[test]
fn a_commit_without_a_timestamp_is_never_sent() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, []);
    let bytes = Bytes::from_static(b"{\"commitInfo\":{}}\n");
    let e = env
        .with_log(&catalog, move |log| log.put(v, bytes))
        .unwrap_err();
    assert!(e.to_string().contains("no in-commit timestamp"), "{e}");
    assert!(catalog.names().is_empty() && env.staged().is_empty());
}

#[test]
fn a_failed_stage_write_is_never_sent() {
    let store = HookStore::new(Arc::new(crate::TestLocalStore::new()));
    let env = Env::on("partitioned", Arc::clone(&store) as _);
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, []);
    store.on_put(".json", true, || {});
    assert!(env.put(&catalog, v, "w").is_err());
    assert!(catalog.names().is_empty());
}

#[test]
fn publishing_stops_at_a_gap_or_a_missing_file() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v + 2, []);
    let held = [
        env.stage(v, &name(v, "a"), &commit("a")),
        env.stage(v + 2, &name(v + 2, "c"), &commit("c")),
    ];
    catalog.with(|s| s.held.extend(held));
    let e = env.with_log(&catalog, make_up).unwrap_err();
    assert!(e.to_string().contains("skips it"), "{e}");
    assert!(env.logged(v).is_some() && env.logged(v + 2).is_none());
    catalog.with(|s| assert_eq!(s.published, [v]));

    // Now the list starts after a version nobody has.
    let e = env.with_log(&catalog, make_up).unwrap_err();
    assert!(e.to_string().contains("neither in the log"), "{e}");
    assert!(env.logged(v + 2).is_none());

    catalog.with(|s| s.held = vec![ratified(v + 1, &name(v + 1, "b"))]);
    let e = env.with_log(&catalog, make_up).unwrap_err();
    assert!(e.to_string().contains("staged file is missing"), "{e}");
    catalog.with(|s| assert_eq!(s.published, [v]));
}

#[test]
fn publishing_a_commit_already_in_the_log_checks_its_bytes() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let file = env.log.join(format!("{v:020}.json"));
    let catalog = Catalog::at(v, []);
    let held = env.stage(v, &name(v, "a"), &commit("a"));
    catalog.with(|s| s.held.push(held));

    std::fs::write(&file, commit("other")).unwrap();
    let e = env.with_log(&catalog, make_up).unwrap_err();
    assert!(e.to_string().contains("another commit"), "{e}");
    catalog.with(|s| assert!(s.published.is_empty()));

    std::fs::write(&file, commit("a")).unwrap();
    env.with_log(&catalog, make_up).unwrap();
    catalog.with(|s| assert_eq!(s.published, [v]));

    // Published by another writer, its staged file gone, and not reported yet.
    catalog.with(|s| s.held = vec![ratified(v, &name(v, "gone"))]);
    env.with_log(&catalog, make_up).unwrap();
    catalog.with(|s| assert_eq!(s.published, [v, v]));
}

#[test]
fn a_listed_file_name_must_be_a_plain_name_of_its_version() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let bad = [
        name(v + 1, "a"),
        format!("{v:020}.json"),
        format!("{v:020}..json"),
        name(v, "../../x"),
        name(v, "a%2Fb"),
        name(v, "a?b"),
        name(v, "a#b"),
        name(v, "a\\b"),
        format!("{v:020}.a.parquet"),
    ];
    for file_name in bad {
        let catalog = Catalog::at(v, []);
        catalog.with(|s| s.held.push(ratified(v, &file_name)));
        let e = env.with_log(&catalog, move |log| log.read(v)).unwrap_err();
        assert!(e.to_string().contains("invalid name"), "{file_name}: {e}");
    }
}

#[test]
fn a_version_nobody_has_reads_as_none() {
    let env = Env::of("partitioned");
    let v = env.latest() + 1;
    let catalog = Catalog::at(v - 1, []);
    let read = env.with_log(&catalog, move |log| (log.read(v - 1), log.read(v)));
    assert!(read.0.unwrap().is_some(), "from the log");
    assert_eq!(read.1.unwrap(), None);
}
