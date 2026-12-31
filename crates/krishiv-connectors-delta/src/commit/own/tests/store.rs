// SPDX-License-Identifier: Apache-2.0
//! Test P8 of the design, the part below the commit loop: what [`OwnPut`] makes of each answer of
//! a store, on a scripted [`LogStore`]; and what [`TableLog`] answers on a real directory.

use std::cell::RefCell;
use std::collections::VecDeque;

use bytes::Bytes;
use krishiv_common::error::{ErrorClass, KrishivError, OperationCanceled};

use super::*;
use crate::commit::hook_store::HookStore;
use crate::commit::own::store::{LogStore, Put};
use crate::commit::own::{OwnPut, Sent, TableLog, commit_bytes};

/// What one put of the scripted store does.
enum Step {
    /// A conditional put that is answered.
    Answer,
    /// The file is written (these bytes), and the answer is lost.
    LostAfter(&'static str),
    /// Nothing is written, and there is no clear answer.
    LostBefore,
    /// Refused before anything is sent.
    Refuse,
}

/// One commit file, and the puts it saw.
#[derive(Default)]
struct Scripted {
    steps: RefCell<VecDeque<Step>>,
    file: RefCell<Option<Bytes>>,
    sent: RefCell<Vec<Bytes>>,
    down: RefCell<bool>,
}

const OURS: &str = r#"{"commitInfo":{"tags":{"krishiv.writeId":"w"}}}
{"add":{}}
"#;
const OTHERS: &str = r#"{"commitInfo":{"tags":{"krishiv.writeId":"x"}}}
"#;
const SPARKS: &str = r#"{"commitInfo":{"operation":"WRITE"}}
"#;
const CUT_OFF: &str = r#"{"commitInfo":{"tags":{"krishiv.wri"#;

fn cancelled() -> KrishivError {
    OperationCanceled {}.into()
}

fn no_answer() -> KrishivError {
    krishiv_common::error::InternalError {
        message: "no answer".to_owned(),
    }
    .into()
}

impl Scripted {
    fn of(steps: impl IntoIterator<Item = Step>) -> Self {
        Self {
            steps: RefCell::new(steps.into_iter().collect()),
            ..Self::default()
        }
    }

    fn holds(self, file: &'static str) -> Self {
        self.set(file);
        self
    }

    fn set(&self, file: &'static str) {
        *self.file.borrow_mut() = Some(Bytes::from_static(file.as_bytes()));
    }
}

impl LogStore for Scripted {
    fn put(&self, version: u64, bytes: Bytes) -> Result<Put, KrishivError> {
        assert_eq!(version, 7);
        let step = self.steps.borrow_mut().pop_front().expect("one more put");
        if matches!(step, Step::Refuse) {
            return Err(cancelled());
        }
        self.sent.borrow_mut().push(bytes.clone());
        match step {
            Step::LostAfter(file) => self.set(file),
            Step::Answer if self.file.borrow().is_some() => return Ok(Put::Exists),
            Step::Answer => {
                *self.file.borrow_mut() = Some(bytes);
                return Ok(Put::Written);
            }
            Step::LostBefore | Step::Refuse => {}
        }
        Ok(Put::Unknown(no_answer()))
    }

    fn read(&self, version: u64) -> Result<Option<Bytes>, KrishivError> {
        assert_eq!(version, 7);
        if *self.down.borrow() {
            return Err(cancelled());
        }
        Ok(self.file.borrow().clone())
    }
}

fn ours() -> OwnPut {
    OwnPut::new(7, "w", Bytes::from_static(OURS.as_bytes()))
}

#[track_caller]
fn unresolved(sent: Result<Sent, KrishivError>) -> KrishivError {
    match sent {
        Ok(Sent::Unresolved(error)) => error,
        other => panic!("resolved: {other:?}"),
    }
}

#[test]
fn a_clear_answer_settles_the_commit() {
    let log = Scripted::of([Step::Answer]);
    let sent = ours().send(&log);
    assert!(matches!(sent, Ok(Sent::Landed { read_back: false })));
    for file in [OTHERS, SPARKS] {
        let log = Scripted::of([Step::Answer]).holds(file);
        assert!(matches!(ours().send(&log), Ok(Sent::Lost)), "{file}");
    }
}

#[test]
fn an_unclear_put_is_settled_by_the_write_id() {
    let log = Scripted::of([Step::LostAfter(OURS)]);
    let sent = ours().send(&log);
    assert!(matches!(sent, Ok(Sent::Landed { read_back: true })));
    let log = Scripted::of([Step::LostAfter(OTHERS)]);
    assert!(matches!(ours().send(&log), Ok(Sent::Lost)));
}

#[test]
fn a_missing_file_settles_nothing_and_the_same_bytes_go_again() {
    let log = Scripted::of([Step::LostBefore, Step::Answer]);
    let mut put = ours();
    assert!(unresolved(put.send(&log)).to_string().contains("no answer"));
    assert!(matches!(put.send(&log), Ok(Sent::Landed { .. })));
    let sent = log.sent.borrow();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
}

#[test]
fn a_put_that_lands_late_is_found_by_the_resend() {
    for (late, landed) in [(OURS, true), (OTHERS, false)] {
        let log = Scripted::of([Step::LostBefore, Step::Answer]);
        let mut put = ours();
        unresolved(put.send(&log));
        log.set(late);
        let sent = put.send(&log).unwrap();
        assert_eq!(matches!(sent, Sent::Landed { .. }), landed, "{late}");
        assert_eq!(matches!(sent, Sent::Lost), !landed, "{late}");
    }
}

#[test]
fn settling_reads_the_file_and_sends_nothing() {
    let log = Scripted::of([Step::LostBefore]);
    let mut put = ours();
    unresolved(put.send(&log));
    unresolved(Ok(put.settle(&log)));
    log.set(OTHERS);
    assert!(matches!(put.settle(&log), Sent::Lost));
    log.set(OURS);
    assert!(matches!(put.settle(&log), Sent::Landed { read_back: true }));
    assert_eq!(log.sent.borrow().len(), 1);
}

#[test]
fn a_cut_off_file_is_never_another_writers() {
    let log = Scripted::of([Step::LostAfter(CUT_OFF), Step::Answer, Step::Answer]);
    let mut put = ours();
    unresolved(put.send(&log));
    let error = unresolved(put.send(&log)).to_string();
    assert!(error.contains("version 7 cannot be read back"), "{error}");
    log.set(OURS);
    assert!(matches!(put.send(&log), Ok(Sent::Landed { .. })));
    let log = Scripted::of([Step::Answer]).holds("");
    unresolved(ours().send(&log));
}

#[test]
fn a_store_that_stays_down_leaves_it_unresolved() {
    let log = Scripted::of([Step::LostAfter(OURS), Step::Answer]);
    *log.down.borrow_mut() = true;
    let mut put = ours();
    assert!(unresolved(put.send(&log)).to_string().contains("no answer"));
    let error = unresolved(put.send(&log));
    assert_eq!(error.error_class(), ErrorClass::OperationCanceled);
}

#[test]
fn a_refusal_is_final_only_before_the_first_send() {
    let log = Scripted::of([Step::Refuse]);
    let error = ours().send(&log).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::OperationCanceled);

    let log = Scripted::of([Step::LostBefore, Step::Refuse, Step::Refuse]);
    let mut put = ours();
    unresolved(put.send(&log));
    let error = unresolved(put.send(&log));
    assert_eq!(error.error_class(), ErrorClass::OperationCanceled);
    log.set(OURS);
    assert!(matches!(put.send(&log), Ok(Sent::Landed { .. })));
}

const TABLE: &str = "partitioned";

/// The commit file [`build`] makes of the plain append, and the version it goes to.
fn built(env: &Env) -> (u64, Bytes) {
    let snapshot = env.snapshot();
    env.on_pool(move |e| {
        let p = prepared(&snapshot, staged());
        let actions = build(e, &snapshot, &p, &stamp(1, None)).unwrap();
        (snapshot.version() + 1, commit_bytes(actions, "t").unwrap())
    })
}

#[test]
fn the_table_log_writes_once() {
    let env = Env::of(TABLE);
    let (version, bytes) = built(&env);
    let file = env.log.join(format!("{version:020}.json"));
    let sent = bytes.clone();
    env.on_pool(move |e| {
        let log = TableLog::new(e, "t");
        assert!(log.read(version).unwrap().is_none());
        assert!(matches!(log.put(version, bytes.clone()), Ok(Put::Written)));
        assert_eq!(log.read(version).unwrap().unwrap(), bytes);
        let other = Bytes::from_static(OTHERS.as_bytes());
        assert!(matches!(log.put(version, other), Ok(Put::Exists)));
        // The bytes `build` makes carry the write id where `owner` looks for it.
        let mut again = OwnPut::new(version, "w", bytes);
        assert!(matches!(again.send(&log), Ok(Sent::Landed { .. })));
    });
    assert_eq!(std::fs::read(file).unwrap(), sent);
    assert_eq!(env.snapshot().version(), version);
}

#[test]
fn the_table_log_tells_a_lost_answer_from_a_refusal() {
    let hooks = HookStore::new(Arc::new(crate::TestLocalStore::new()));
    let env = Env::on(TABLE, Arc::clone(&hooks) as _);
    let (version, bytes) = built(&env);
    let name = format!("_delta_log/{version:020}.json");
    env.on_pool(move |e| {
        let log = TableLog::new(e, "t");
        let mut put = OwnPut::new(version, "w", bytes);
        hooks.on_put(&name, false, || {});
        unresolved(put.send(&log));
        hooks.on_put(&name, true, || {});
        assert!(matches!(put.send(&log), Ok(Sent::Landed { .. })));
    });
}

#[test]
fn the_table_log_sends_nothing_when_cancelled_or_over_the_limit() {
    let env = Env::of(TABLE);
    let (version, bytes) = built(&env);
    let limit = usize::try_from(DeltaLimits::default().max_metadata_bytes).unwrap();
    let cancel = Arc::clone(&env.cancel);
    env.on_pool(move |e| {
        let log = TableLog::new(e, "t");
        let error = log.put(version, vec![b' '; limit + 1].into()).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
        cancel.cancel();
        let error = log.put(version, bytes).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::OperationCanceled);
    });
    assert!(!env.log.join(format!("{version:020}.json")).exists());
}
